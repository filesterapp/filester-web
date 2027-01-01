// SPDX-License-Identifier: AGPL-3.0-only

// The sending side of a transfer.

import {
  BUFFERED_HIGH, BUFFERED_LOW, CHUNK_SIZE, CONNECT_TIMEOUT_MS, DIRECT_P2P_FAILURE, DONE_MARKER,
  DONE_TIMEOUT_MS, EOF_MARKER, GATHER_COMPLETE_MS, HALF_TRICKLE_MS, NEXT_FILE_MARKER, RTC_CONFIG,
  TURN_FALLBACK_MS, ANSWER_WAIT_MS, STALL_FAILURE, STALL_TIMEOUT_MS,
  candidatePayload, chunkSizeForRemoteSdp, sleep, wireIceWatchdog,
} from "./protocol.js";
import { createInitialTcpCandidates, isNativeSendAdmissionSize, shouldPreferInitialTcp, shouldRequestReceiveBatch } from "./initial_tcp_candidates.js";
import { LANE_HEADER_BYTES, LANE_MARKER_PREFIX, LANE_MAX_EXTRA, LANE_MIN_BYTES, LANE_PROTOCOL, createLaneScheduler, createSendLanes, encodeLaneControl, laneCountFor, lanesDisabledLocally, negotiatedLaneCount, parseLaneControl, readLaneRoute } from "./lanes2.js";
import { createFixedOfferDeadline, isOfferDeadlineExpired } from "./offer_lifecycle.js";
import { MAX_RESUME_ATTEMPTS, RESUME_ACK_TIMEOUT_MS, RESUME_OFFSET_MISSING, isResumeableFailure, parseResumeMarker, planResumeSend, shouldAttemptByteResume } from "./resume.js";
import { NEGOTIATED_RECEIVE_BATCH_BYTES, NEGOTIATED_SEND_BURST_LIMIT_BYTES, SEND_BURST_LIMIT_BYTES, hasChromiumBrand, observeSendBurstRoute, readSendRouteClass, selectSendBurstLimit } from "./send_burst_limit.js";
import { finishSending } from "./send_completion.js";
import { serverIso } from "./server_clock.js";
import { sendFilePayload } from "./send_file_payload.js";
import { fetchStartRelayServers, withStartRelay } from "./start_relay.js";
import { PEER_STORAGE_FULL, isStorageFullNotice } from "./storage_full.js";
import { CREDIT_MARKER_PREFIX, createSendCredit, parseCreditMarker } from "./transfer_credit.js";
import { fetchTurnTiers } from "./turn.js";

// How often the offer is repeated until the recipient answers.
const OFFER_REPUBLISH_MS = 2_000;

// Initial offers that have been published but not answered yet. pagehide is
// used instead of unload so the page remains eligible for the back/forward
// cache. We only publish the close control frame here; the fixed offer
// deadline remains the authority if the socket is already gone.
const unansweredOfferClosers = new Set();
if (typeof window !== "undefined") {
  window.addEventListener("pagehide", (event) => {
    // A persisted page may be restored intact from bfcache. Leave its offers
    // live; when it resumes, the same absolute deadline still bounds them.
    if (event.persisted) return;
    for (const closeOffer of [...unansweredOfferClosers]) {
      try { closeOffer(); } catch (_) { /* best-effort during page teardown */ }
    }
  });
}

// We're the offerer: create the datachannel, publish a half-trickle offer to
// `device:<code>`, trickle candidates on `session:<sessionId>` after the
// answer proves the receiver is subscribed, then stream each file with
// backpressure and wait for the receiver's DONE ack before teardown.

// Backpressure wait with a stall watchdog.
// Without this, a peer that stops reading (or a dead path that never
// closes the channel) leaves bufferedamountlow unfired and the UI stuck
// on "Sending" at whatever networkSent last painted — often a few hundred
// KB once the 8 MiB send buffer has filled.
//
// `isAlive` should return false once fail()/cleanup has run so an ICE
// teardown unblocks the send loop instead of racing it.
// `ackedBytes` reports how many bytes the receiver has confirmed writing. A
// receiver on slow storage holds its SCTP window at zero — bufferedAmount
// stops moving while the transfer is perfectly healthy — but it keeps
// reporting a rising offset. Tearing that down was the original bug, so
// either signal counts as life.
function waitForDrain(dc, { onProgress, isAlive, ackedBytes } = {}) {
  if (dc.bufferedAmount <= BUFFERED_LOW) return Promise.resolve();
  return new Promise((resolve, reject) => {
    dc.bufferedAmountLowThreshold = BUFFERED_LOW;
    let lastBuffered = dc.bufferedAmount;
    let lastAcked = typeof ackedBytes === "function" ? ackedBytes() : 0;
    let lastProgress = Date.now();
    let paintTimer = null;
    let pollTimer = null;

    const cleanup = () => {
      if (paintTimer) clearInterval(paintTimer);
      if (pollTimer) clearInterval(pollTimer);
      dc.removeEventListener("bufferedamountlow", onLow);
    };
    const onLow = () => {
      cleanup();
      resolve();
    };
    const tick = () => {
      if (typeof isAlive === "function" && !isAlive()) {
        cleanup();
        reject(new Error("transfer aborted"));
        return;
      }
      if (dc.readyState !== "open") {
        cleanup();
        reject(new Error("channel closed mid-transfer"));
        return;
      }
      const buffered = dc.bufferedAmount;
      if (buffered <= BUFFERED_LOW) {
        cleanup();
        resolve();
        return;
      }
      const acked = typeof ackedBytes === "function" ? ackedBytes() : lastAcked;
      if (buffered < lastBuffered || acked > lastAcked) {
        lastBuffered = buffered;
        lastAcked = acked;
        lastProgress = Date.now();
      } else if (Date.now() - lastProgress > STALL_TIMEOUT_MS) {
        cleanup();
        reject(new Error(STALL_FAILURE));
      }
      if (onProgress) onProgress();
    };

    dc.addEventListener("bufferedamountlow", onLow);
    // Poll so platforms that skip bufferedamountlow still make progress
    // checks, and so the stall clock advances without depending on the event.
    pollTimer = setInterval(tick, 100);
    if (onProgress) paintTimer = setInterval(onProgress, 50);
  });
}

// laneRoutes: "any" (default) opens parallel lanes on wide-area routes,
// relayed ones included; "direct" only where the route does not go through a
// relay; "off" never.
// The broker's refusals of an offer, as the failure shown.
const REFUSALS = Object.freeze({
  unknown_code: "no open page has this code",
});

/** A session id nobody can guess: whoever knows it can join the handshake. */
function newSessionId(ownCode) {
  const bytes = crypto.getRandomValues(new Uint8Array(12));
  return `${ownCode}_${Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("")}`;
}

/**
 * Sends `files` to the page that shows `targetCode`. `ownCode` is this page's
 * own code, shown to the recipient. `slot.update(patch)` gets
 * { status, sent }; the last status is "Done" or "Failed: …".
 */
export async function sendFiles({ signaling, ownCode, targetCode, files, slot, preferInitialTcp, limitSendBurst = true, preferReceiveBatch = true, laneRoutes = "any" }) {
  const initialTcpPreference = preferInitialTcp;
  const sessionId = newSessionId(ownCode);
  const answerChannel = `session:${sessionId}`;
  const targetChannel = `device:${targetCode}`;

  // Ask for relay credentials while the handshake and the direct-connect
  // window run, so a network that blocks direct connections finds them
  // ready. A failure here belongs to the relay stage, not to a transfer
  // whose direct path may still succeed.
  fetchTurnTiers().catch(() => {});

  // A text or link starts with the self-hosted relay next to STUN
  // (start_relay.js); files, and a snippet without credentials in time,
  // start direct-only. Reused by the resume reconnect below.
  const peerConfig = withStartRelay(RTC_CONFIG, await fetchStartRelayServers(files, () => fetchTurnTiers()));
  let pc = new RTCPeerConnection(peerConfig);
  let dc = pc.createDataChannel("filester");
  dc.binaryType = "arraybuffer";
  dc.bufferedAmountLowThreshold = BUFFERED_LOW;

  let sent = 0;
  let peerResumeCapable = false;
  let peerFlowControl = false;
  let flowControlAnswered = false;
  let requestedReceiveBatchBytes = null;
  let negotiatedSendBurstLimitBytes = SEND_BURST_LIMIT_BYTES;
  let requestedLanes = null;
  let negotiatedLanes = 0;
  let sendLanes = null;
  let laneScheduler = null;
  let laneTimer = null;
  const closeLanes = () => {
    if (laneTimer) clearInterval(laneTimer);
    laneTimer = null;
    sendLanes?.close();
    sendLanes = null;
    laneScheduler?.close();
    laneScheduler = null;
  };
  let sendCredit = null;
  let stopSendBurstRouteWatch = null;
  let earlyCredit = null;
  let initialTcpCandidates = null;
  const pendingRemoteDescriptions = new WeakSet();
  const stopInitialTcpCandidates = ({ discard = true } = {}) => {
    const gate = initialTcpCandidates;
    initialTcpCandidates = null;
    if (discard) gate?.dispose();
    else gate?.release();
  };
  let resumeAttempts = 0;
  let resumeCursor = { i: 0, off: 0 };
  let gotResumeCursor = false;
  let resumeInFlight = false;
  let resumeAckResolve = null;
  let sendLoopRunning = false;
  // Highest byte count the receiver has confirmed writing. Advances only on a
  // receiver-sent frame, so it proves the far application is consuming —
  // unlike bufferedAmount, which a zero receive window pins.
  let recvAckedBytes = 0;
  let resumeAbandonedPublished = false;
  const total = files.reduce((a, f) => a + f.size, 0);

  // Repaint progress at most once per animation frame. The send loop fires
  // thousands of times a second on a fast link; a DOM write per 64 KB chunk
  // (bar reflow + textContent) starves the SAME main thread that runs
  // dc.send, throttling throughput — the receiver already
  // throttles its paint this way (receiver.js schedulePaint).
  // The byte counter (`sent`) stays exact; only the DOM write is coalesced,
  // and the terminal "Done"/"Failed" updates paint the true final value.
  let paintPending = false;
  const schedulePaint = () => {
    if (paintPending) return;
    paintPending = true;
    requestAnimationFrame(() => {
      paintPending = false;
      // What still waits in the buffer does not count as sent.
      const networkSent = Math.max(0, sent - dc.bufferedAmount);
      slot.update({ sent: networkSent });
    });
  };

  const localCandidates = [];
  let canTrickle = false;
  let offerPayload = null;
  let offerTimer = null;
  let offerDeadline = null;
  let offerExpiresAt = null;
  let offerStarted = false;
  let initialAnswerReceived = false;
  let offerClosedSent = false;
  let watchdog = null;
  let failed = false;
  // Negotiated send chunk size — clamped to the peer's SCTP max-message-size
  // once the answer lands. Defaults to the ceiling until then.
  let chunkSize = CHUNK_SIZE;

  // Staged TURN relay fallback. The sender is the offerer, so IT must drive
  // the relay ICE restarts: stage 1 retries over the primary relay, stage 2
  // adds the escalation tier (TURN over TLS) for networks that also block
  // UDP/TCP-3478 egress. Each stage gets one TURN_FALLBACK_MS window;
  // the watchdog owns the final verdict.
  let relayStage = 0; // 0 = direct attempt, 1 = primary relay, 2 = escalation
  let relayTiers = null;
  let awaitingRestartAnswer = false;
  // Each (re)published offer carries an incrementing generation the receiver
  // echoes back on its answer, so an answer for an EARLIER generation (a slow
  // stage-1 answer arriving after the stage-2 offer, or a broker replay) is
  // dropped instead of applied against the wrong offer. 0 = the initial offer.
  let offerGen = 0;

  // The data channel's open event, promoted to a promise the send path can
  // await. Rejected only via fail(), so the relay fallback can extend the
  // wait past the old fixed answer timeout without a second timer racing it.
  let openResolve, openReject;
  let dcOpenPromise = new Promise((res, rej) => { openResolve = res; openReject = rej; });
  dcOpenPromise.catch(() => {}); // verdict surfaces via the awaiting try/catch
  // dc-open safety net (see pc.onconnectionstatechange below): ICE can reach
  // connected while DTLS/SCTP never bring the channel up, so dc.onopen may
  // never fire; a deadline is armed on 'connected' and cleared here on open.
  let dcOpenTimer = null;
  // Once-open latch: after the channel has opened, the connect/answer
  // deadline machinery below must never re-arm — a mid-transfer path flap
  // (failed→connected with a dead dc) would otherwise resurrect the
  // "couldn't connect" verdict on an established transfer.
  let dcEverOpened = false;
  const bindDataChannel = (channel) => {
    dc = channel;
    dc.binaryType = "arraybuffer";
    dc.bufferedAmountLowThreshold = BUFFERED_LOW;
    dc.onopen = () => {
      if (channel !== dc || failed) return;
      dcEverOpened = true;
      initialTcpCandidates?.connected();
      openResolve();
      if (dcOpenTimer) { clearTimeout(dcOpenTimer); dcOpenTimer = null; }
    };
    dc.onmessage = (e) => {
      if (channel !== dc || failed) return;
      if (typeof e.data !== "string") return;
      if (e.data.startsWith(LANE_MARKER_PREFIX)) {
        try {
          const control = parseLaneControl(e.data);
          if (control) sendLanes?.handleControl(control);
        } catch (error) { fail(error); }
        return;
      }
      if (e.data.startsWith(CREDIT_MARKER_PREFIX)) {
        if (!peerFlowControl) return;
        try {
          if (sendCredit) {
            if (sendCredit.accept(e.data)) {
              recvAckedBytes = Math.max(recvAckedBytes, sendCredit.consumed);
              if (watchdog) watchdog.noteProgress();
              laneScheduler?.noteConsumed();
            }
          } else {
            const grant = parseCreditMarker(e.data, { sessionId });
            if (!grant) return;
            if (earlyCredit) {
              const previous = parseCreditMarker(earlyCredit);
              if (grant.epoch !== previous.epoch) return;
              if (grant.consumed !== previous.consumed || grant.window !== previous.window) {
                throw new Error("invalid early receiver credit acknowledgement");
              }
            } else {
              earlyCredit = e.data;
            }
          }
        } catch (error) { fail(error); }
        return;
      }
      const cursor = parseResumeMarker(e.data);
      if (cursor) {
        peerResumeCapable = true;
        // Every frame is proof the receiver's app is alive AND draining,
        // which is what the stall watchdog needs: a zero SCTP receive window
        // looks identical to a dead peer from bufferedAmount alone.
        const acked = planResumeSend(cursor, files.map((f) => f.size)).sent;
        if (acked > recvAckedBytes) recvAckedBytes = acked;
        // Only the FIRST frame of a (re)connection is a seek instruction: it
        // is the one the receiver derives from the parked file's length.
        // Later frames report progress and must not move the send cursor.
        if (gotResumeCursor) return;
        gotResumeCursor = true;
        resumeCursor = cursor;
        if (resumeAckResolve) resumeAckResolve(cursor);
      }
    };
    dc.addEventListener("close", () => {
      if (channel === dc && sendCredit) sendCredit.close(new Error("channel closed mid-transfer"));
    });
    if (dc.readyState === "open") {
      dcEverOpened = true;
      initialTcpCandidates?.connected();
      openResolve();
    }
  };
  bindDataChannel(dc);

  // Resolves the moment the first host candidate is gathered (half-trickle
  // publish trigger) / when ICE gathering completes (legacy complete-offer
  // trigger). Bounded waits below cap how long we'll hold either path.
  let resolveFirstHost;
  const firstHostCandidate = new Promise((r) => { resolveFirstHost = r; });
  let resolveGathered;
  const gatheringComplete = new Promise((r) => { resolveGathered = r; });
  pc.onicegatheringstatechange = () => {
    if (pc.iceGatheringState === "complete") resolveGathered();
  };

  // Cleared in cleanup; assigned once the offer is published.
  let answerTimer = null;

  const publishOfferClosed = () => {
    // A close frame only finalizes the unanswered INITIAL device-channel
    // offer. Session-channel ICE restart offers are a separate lifecycle.
    if (
      !offerStarted ||
      offerClosedSent ||
      initialAnswerReceived ||
      pc.currentRemoteDescription ||
      dcEverOpened
    ) {
      return;
    }
    // Exactly one attempt per initial offer, even if the socket disappears
    // during pagehide. Receivers still enforce offerExpiresAt independently.
    offerClosedSent = true;
    unansweredOfferClosers.delete(publishOfferClosed);
    try {
      signaling.publish(targetChannel, JSON.stringify({
        offerClosed: true,
        sessionId,
        expiresAt: offerExpiresAt,
      }));
    } catch (_) {
      /* best-effort */
    }
  };

  let onMessage;
  const teardownMedia = () => {
    stopInitialTcpCandidates();
    stopSendBurstRouteWatch?.();
    stopSendBurstRouteWatch = null;
    if (sendCredit) sendCredit.close(new Error("channel closed mid-transfer"));
    sendCredit = null;
    earlyCredit = null;
    if (dcOpenTimer) { clearTimeout(dcOpenTimer); dcOpenTimer = null; }
    if (watchdog) {
      try { watchdog.cancel(); } catch (_) {}
      watchdog = null;
    }
    try { dc && dc.close(); } catch (_) {}
    try { pc && pc.close(); } catch (_) {}
  };

  const cleanup = () => {
    // Must precede local teardown: once the peer/socket is gone there may be
    // no opportunity to retract an unanswered card from the receiver.
    publishOfferClosed();
    unansweredOfferClosers.delete(publishOfferClosed);
    if (offerTimer) clearInterval(offerTimer);
    offerTimer = null;
    if (answerTimer) { clearTimeout(answerTimer); answerTimer = null; }
    closeLanes();
    teardownMedia();
    try { signaling.removeEventListener("message", onMessage); } catch (_) {}
    if (!resumeInFlight) signaling.unsubscribe(answerChannel);
  };

  const publishResumeAbandoned = () => {
    if (!peerResumeCapable || resumeAbandonedPublished) return;
    resumeAbandonedPublished = true;
    try {
      signaling.publish(answerChannel, JSON.stringify({
        resumeAbandoned: true,
        sessionId,
      }));
    } catch (_) {
      /* best-effort; the receiver's backstop timer still covers us */
    }
  };

  // Set once the receiver says it has no room left: reconnecting cannot help.
  let peerStorageFull = null;

  const tryBeginResume = (reason) => {
    if (failed || !dcEverOpened || peerStorageFull) return false;
    if (!shouldAttemptByteResume({
      peerResumeCapable,
      attempts: resumeAttempts,
      maxAttempts: MAX_RESUME_ATTEMPTS,
      cancelled: false,
      completed: false,
      failed,
    })) {
      // Out of attempts: tell the parked receiver over the signalling socket
      // so it fails now instead of sitting out the whole RESUME_OFFER_WAIT_MS
      // backstop. The socket is the right channel for "I am giving up" — it
      // still works precisely when the peer connection does not.
      publishResumeAbandoned();
      return false;
    }
    if (resumeInFlight) return true;
    resumeInFlight = true;
    resumeAttempts += 1;
    slot.update({ status: "Reconnecting…" });
    reconnectForResume().catch((e) => {
      resumeInFlight = false;
      if (tryBeginResume(e)) return;
      fail(e);
    });
    return true;
  };

  const fail = (e) => {
    if (failed) return;
    if (peerStorageFull) e = peerStorageFull;
    if (resumeInFlight) {
      openReject(e);
      return;
    }
    if (dcEverOpened && isResumeableFailure(e) && tryBeginResume(e)) {
      return;
    }
    // Finalize a still-visible initial offer before recording/tearing down
    // the local failure. cleanup() repeats the call safely for other paths.
    publishOfferClosed();
    failed = true;
    console.error("filester send failed:", e);
    slot.update({ status: `Failed: ${e && e.message ? e.message : e}` });
    cleanup();
    openReject(e); // release a pending dc-open wait; no-op once open
  };

  // ICE restart on the session channel. Used for TURN fallback stages
  // (`relay: true`) and mid-transfer recovery (no relay flag). The receiver
  // (PreparedReceiver._onSignal) answers any restart offer. DTLS/SCTP and the data channel
  // survive the restart.
  let iceRestartInFlight = false;
  const publishIceRestart = async ({ relay = false, servers = null } = {}) => {
    if (failed || iceRestartInFlight) return;
    iceRestartInFlight = true;
    sendCredit?.disableSoftLimit();
    stopInitialTcpCandidates();
    try {
      if (servers) {
        // Post-P2P TURN stage: TURN servers only + iceTransportPolicy
        // relay so ICE commits to the relay instead of re-probing the
        // host/srflx pairs that already failed the direct window.
        // Mid-transfer recovery calls this without `servers` and keeps
        // the original all-policy STUN config.
        await pc.setConfiguration({
          ...RTC_CONFIG,
          iceServers: servers,
          ...(relay ? { iceTransportPolicy: "relay" } : {}),
        });
      }
      if (typeof pc.restartIce === "function") pc.restartIce();
      await pc.setLocalDescription(await pc.createOffer({ iceRestart: true }));
      offerGen += 1;
      awaitingRestartAnswer = true;
      signaling.publish(answerChannel, JSON.stringify({
        offer: pc.localDescription,
        sessionId,
        trickle: true,
        restart: true,
        ...(requestedReceiveBatchBytes == null ? {} : { receiveBatchBytes: requestedReceiveBatchBytes }),
        ...(requestedLanes == null ? {} : { lanes: requestedLanes, laneProtocol: LANE_PROTOCOL }),
        gen: offerGen,
        ...(relay ? { relay: true } : {}),
        // Grant the exact tier used by this restart, so the receiver can
        // allocate a relay candidate too.
        ...(relay && Array.isArray(servers) && servers.length
          ? { relayServers: servers }
          : {}),
      }));
    } finally {
      iceRestartInFlight = false;
    }
  };

  const runRelayStage = async (stage) => {
    slot.update({ status: "Retrying via relay…" });
    try {
      // Browsers without live setConfiguration (older Firefox) can't swap
      // ICE servers into an existing connection — no fallback possible, so
      // surface the plain direct-failure message instead of a raw TypeError.
      if (typeof pc.setConfiguration !== "function") {
        fail(new Error(DIRECT_P2P_FAILURE));
        return;
      }
      if (stage === 1) {
        // Throws with a relay-specific message on auth/404/empty — never
        // silently collapse into DIRECT_P2P_FAILURE.
        relayTiers = await fetchTurnTiers();
        // The direct connection can land DURING the awaited creds fetch —
        // don't churn a live connection through a relay restart if it did.
        if (failed || dc.readyState === "open") return;
        // Stage 1 uses ONLY the primary tier. Without one, go straight to
        // escalation and spend that single shot here.
        let servers = relayTiers.primary;
        if (!servers.length) {
          relayStage = 2;
          servers = relayTiers.escalation;
        }
        if (!servers.length) {
          fail(new Error("relay returned empty credentials"));
          return;
        }
        await publishIceRestart({ relay: true, servers });
      } else {
        // Superset config: if the primary relay were reachable, stage 1
        // would already have connected — keeping it costs nothing.
        await publishIceRestart({
          relay: true,
          servers: [...relayTiers.primary, ...relayTiers.escalation],
        });
      }
    } catch (e) {
      fail(e);
    }
  };

  // First refusal on every would-be connect failure (see wireIceWatchdog).
  // Returning true means a new stage is in flight with a fresh window.
  // allowEscalate:false → only stage 0→1 (immediate TURN on path failure).
  // allowEscalate:true  → window expired; may burn stage 2.
  const onDirectFailure = ({ allowEscalate = true } = {}) => {
    if (initialTcpCandidates?.holding) {
      initialTcpCandidates.release();
      return true;
    }
    // Before the answer, TURN can't renegotiate — the answer-wait timer
    // owns that failure with a clearer message.
    if (!pc.currentRemoteDescription) return false;
    if (relayStage === 0) {
      relayStage = 1;
      if (dcOpenTimer) { clearTimeout(dcOpenTimer); dcOpenTimer = null; }
      watchdog.rearm(TURN_FALLBACK_MS);
      runRelayStage(1);
      return true;
    }
    // Stage 1 still fetching/restarting — keep the armed window; a stale
    // ice 'failed' from the direct checks must not burn escalation or
    // tear the peer down.
    if (relayStage === 1 && !allowEscalate) return true;
    if (
      allowEscalate &&
      relayStage === 1 &&
      relayTiers &&
      relayTiers.escalation.length
    ) {
      relayStage = 2;
      if (dcOpenTimer) { clearTimeout(dcOpenTimer); dcOpenTimer = null; }
      watchdog.rearm(TURN_FALLBACK_MS);
      runRelayStage(2);
      return true;
    }
    // Stage 2 in flight: only window expiry may fail.
    if (relayStage === 2 && !allowEscalate) return true;
    return false;
  };

  // Bound the post-ICE dc-open wait. connectionState 'failed' is owned by
  // wireIceWatchdog (TURN staging / mid-transfer grace). Here we only arm a
  // deadline when connectionState is 'connected' but the data channel never
  // opens (STUN-ok / SCTP-hung middlebox) — and that deadline prefers TURN
  // over an immediate DIRECT_P2P fail.
  const onPcConnectionState = () => {
    if (["disconnected", "failed", "closed"].includes(pc.connectionState)) sendCredit?.disableSoftLimit();
    if (
      pc.connectionState === "connected" &&
      !dcEverOpened &&
      dc.readyState !== "open" &&
      !dcOpenTimer
    ) {
      dcOpenTimer = setTimeout(() => {
        dcOpenTimer = null;
        if (failed || dc.readyState === "open") return;
        if (onDirectFailure({ allowEscalate: true })) return;
        fail(new Error(DIRECT_P2P_FAILURE));
      }, CONNECT_TIMEOUT_MS);
    }
  };
  pc.addEventListener("connectionstatechange", onPcConnectionState);

  const publishCandidate = (candidate) => {
    if (initialTcpCandidates?.hold(candidate, { local: true })) return;
    signaling.publish(answerChannel, JSON.stringify({
      candidate,
      sessionId,
      from: "sender",
    }));
  };

  const flushCandidates = () => {
    canTrickle = true;
    for (const c of localCandidates.splice(0)) publishCandidate(c);
  };

  const candidatePc = pc;
  pc.onicecandidate = (ev) => {
    if (pc !== candidatePc || failed) return;
    const c = candidatePayload(ev.candidate);
    if (!c) return;
    if (c.candidate && c.candidate.includes("typ host")) resolveFirstHost();
    if (canTrickle) publishCandidate(c);
    else localCandidates.push(c);
  };

  // ICE/TURN window starts only after the answer — see answer handler.
  watchdog = wireIceWatchdog({
    pc,
    dcRef: () => dc,
    timeoutMs: CONNECT_TIMEOUT_MS,
    armed: false,
    fail,
    onDirectFailure,
    // The offerer re-gathers
    // so a Wi-Fi↔cellular handoff (or brief path drop) can resume instead of
    // hard-failing the open data channel.
    onEstablishedFailure: () => {
      publishIceRestart().catch((e) => console.debug("ICE restart failed", e));
    },
  });

  // Answer/candidate listener — scoped to this sessionId.
  const remoteCandidates = [];
  let iceWatchdogArmed = false;
  const armIceWatchdog = () => {
    if (iceWatchdogArmed || failed) return;
    iceWatchdogArmed = true;
    if (answerTimer) { clearTimeout(answerTimer); answerTimer = null; }
    watchdog.rearm(CONNECT_TIMEOUT_MS);
    slot.update({ status: "Connecting…" });
  };
  const addRemoteCandidate = async (candidate) => {
    try { await pc.addIceCandidate(candidate); } catch (e) { console.debug("addIceCandidate ignored", e); }
  };
  const receiveRemoteCandidate = async (candidate) => {
    if (initialTcpCandidates?.hold(candidate, { local: false })) return;
    if (!pc.currentRemoteDescription || pendingRemoteDescriptions.has(pc)) remoteCandidates.push(candidate);
    else await addRemoteCandidate(candidate);
  };
  onMessage = async (ev) => {
    const m = ev.detail;
    // The broker refused the offer: nothing will answer it.
    if (m && m.type === "error" && m.ch === targetChannel && REFUSALS[m.error]) {
      fail(new Error(REFUSALS[m.error]));
      return;
    }
    if (!m || m.type !== "message" || m.ch !== answerChannel) return;
    try {
      const env = JSON.parse(m.data);
      // Stop offer re-emit immediately on an explicit decline rather than
      // waiting out the answer watchdog. cleanup() (via fail) clears the
      // republish interval and tears down the half-open peer.
      if (env.rejected && env.sessionId === sessionId) {
        fail(new Error("declined by recipient"));
        return;
      }
      if (isStorageFullNotice(env, sessionId)) {
        peerStorageFull = new Error(PEER_STORAGE_FULL);
        fail(peerStorageFull);
        return;
      }
      // Accept the initial answer AND relay-restart answers, but only for the
      // CURRENT offer generation. A receiver that echoes `gen` lets us drop a
      // stale answer (a slow stage-1 answer that lands after the stage-2
      // offer, or a broker replay) instead of applying it against the wrong
      // offer and mismatching ICE ufrag/pwd. Fallback for a receiver that
      // doesn't echo gen: the old no-remote-description / awaiting gate.
      const genOk = env.gen != null
        ? env.gen === offerGen
        : (!pc.currentRemoteDescription || awaitingRestartAnswer);
      if (env.answer && env.sessionId === sessionId && genOk) {
        if (pendingRemoteDescriptions.has(pc) || (pc.currentRemoteDescription && !awaitingRestartAnswer)) return;
        // Timers can be suspended in a background tab. Do not let an answer
        // received after the absolute initial-offer deadline revive it.
        if (
          !initialAnswerReceived &&
          offerDeadline != null &&
          isOfferDeadlineExpired(offerDeadline, Date.now())
        ) {
          fail(new Error("recipient didn’t accept in time"));
          return;
        }
        if (!initialAnswerReceived) {
          initialAnswerReceived = true;
          unansweredOfferClosers.delete(publishOfferClosed);
        }
        awaitingRestartAnswer = false;
        // Clear Accept wait BEFORE setRemoteDescription — if that timer
        // fires during that await it would fail an already-accepted transfer.
        if (answerTimer) { clearTimeout(answerTimer); answerTimer = null; }
        const answerPc = pc;
        const answerGeneration = offerGen;
        pendingRemoteDescriptions.add(answerPc);
        if (!flowControlAnswered) {
          flowControlAnswered = true;
          peerFlowControl = env.flowControl === 1;
          negotiatedSendBurstLimitBytes = selectSendBurstLimit({
            requestedBatchBytes: requestedReceiveBatchBytes,
            confirmedBatchBytes: env.receiveBatchBytes,
            flowControl: env.flowControl,
          });
          negotiatedLanes = requestedLanes != null && peerFlowControl ? negotiatedLaneCount(env.lanes, { limit: requestedLanes }) : 0;
          if (peerFlowControl) peerResumeCapable = true;
        }
        try {
          let answer = env.answer;
          if (initialTcpCandidates) {
            if (env.trickle !== true || env.flowControl !== 1) {
              stopInitialTcpCandidates({ discard: false });
            } else {
              initialTcpCandidates.answerReceived();
              answer = { type: answer.type, sdp: initialTcpCandidates.filterSdp(answer.sdp, { local: false }) };
            }
          }
          if (failed || pc !== answerPc) return;
          await answerPc.setRemoteDescription(answer);
        }
        catch (error) {
          if (pc === answerPc && offerGen === answerGeneration && !failed) fail(error);
          return;
        }
        finally { pendingRemoteDescriptions.delete(answerPc); }
        if (pc !== answerPc || offerGen !== answerGeneration || failed) return;
        chunkSize = chunkSizeForRemoteSdp(env.answer.sdp);
        if (offerTimer) clearInterval(offerTimer);
        offerTimer = null;
        // First answer: start the ICE/TURN connect budget. Restart answers
        // keep whatever window the relay stage already armed.
        if (!iceWatchdogArmed) armIceWatchdog();
        flushCandidates();
        for (const c of remoteCandidates.splice(0)) await receiveRemoteCandidate(c);
      }
      if (env.candidate && env.sessionId === sessionId && env.from !== "sender") {
        await receiveRemoteCandidate(env.candidate);
      }
      // Answerer saw its ICE path drop while ours still looks connected.
      // Only the offerer can publish a restart offer; honor the request
      // if the data channel is still up (SCTP cannot be revived if not).
      if (env.restartRequest && env.sessionId === sessionId) {
        if (dc && dc.readyState === "open") {
          publishIceRestart().catch((e) =>
            console.debug("ICE restart (from receiver request) failed", e),
          );
        }
      }
    } catch (_) {}
  };
  signaling.addEventListener("message", onMessage);
  signaling.subscribe(answerChannel);

  const awaitResumeCursor = () => {
    if (!peerResumeCapable || gotResumeCursor) return Promise.resolve();
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        resumeAckResolve = null;
        if (gotResumeCursor) {
          resolve();
          return;
        }
        // After a reconnect the receiver already holds bytes and appends
        // whatever arrives next, so restarting at 0 would duplicate them
        // into the partial file. Only a first connection may assume an
        // empty receiver.
        if (resumeAttempts > 0 || peerFlowControl) {
          reject(new Error(RESUME_OFFSET_MISSING));
          return;
        }
        resumeCursor = { i: 0, off: 0 };
        resolve();
      }, RESUME_ACK_TIMEOUT_MS);
      resumeAckResolve = () => {
        clearTimeout(timer);
        resumeAckResolve = null;
        resolve();
      };
    });
  };

  async function reconnectForResume() {
    await sleep(1000 * resumeAttempts);
    if (failed) {
      resumeInFlight = false;
      return;
    }
    teardownMedia();
    remoteCandidates.length = 0;
    dcEverOpened = false;
    gotResumeCursor = false;
    peerFlowControl = false;
    flowControlAnswered = false;
    negotiatedSendBurstLimitBytes = SEND_BURST_LIMIT_BYTES;
    negotiatedLanes = 0;
    closeLanes();
    resumeAckResolve = null;
    relayStage = 0;
    iceWatchdogArmed = false;
    awaitingRestartAnswer = false;
    iceRestartInFlight = false;
    resolveFirstHost = null;
    resolveGathered = null;
    const firstHostAgain = new Promise((r) => { resolveFirstHost = r; });
    const gatheredAgain = new Promise((r) => { resolveGathered = r; });
    dcOpenPromise = new Promise((res, rej) => { openResolve = res; openReject = rej; });
    dcOpenPromise.catch(() => {});

    pc = new RTCPeerConnection(peerConfig);
    dc = pc.createDataChannel("filester");
    bindDataChannel(dc);
    pc.onicegatheringstatechange = () => {
      if (pc.iceGatheringState === "complete" && resolveGathered) resolveGathered();
    };
    pc.onicecandidate = (ev) => {
      const c = candidatePayload(ev.candidate);
      if (!c) return;
      if (c.candidate && c.candidate.includes("typ host") && resolveFirstHost) {
        resolveFirstHost();
      }
      publishCandidate(c);
    };
    pc.addEventListener("connectionstatechange", onPcConnectionState);
    watchdog = wireIceWatchdog({
      pc,
      dcRef: () => dc,
      timeoutMs: CONNECT_TIMEOUT_MS,
      armed: false,
      fail,
      onDirectFailure,
      onEstablishedFailure: () => {
        publishIceRestart().catch((e) => console.debug("ICE restart failed", e));
      },
    });
    await pc.setLocalDescription(await pc.createOffer());
    await Promise.race([firstHostAgain, sleep(HALF_TRICKLE_MS)]);
    offerGen += 1;
    signaling.publish(answerChannel, JSON.stringify({
      offer: pc.localDescription,
      sessionId,
      // A text or link (snippet.js) says so; files keep the old shape.
      files: files.map((f) => (f.filesterKind ? { name: f.name, size: f.size, kind: f.filesterKind } : { name: f.name, size: f.size })),
      trickle: true,
      resume: true,
      flowControl: 1,
      ...(requestedReceiveBatchBytes == null ? {} : { receiveBatchBytes: requestedReceiveBatchBytes }),
        ...(requestedLanes == null ? {} : { lanes: requestedLanes, laneProtocol: LANE_PROTOCOL }),
      gen: offerGen,
    }));
    watchdog.rearm(CONNECT_TIMEOUT_MS);
    slot.update({ status: "Reconnecting…" });
    await dcOpenPromise;
    resumeInFlight = false;
    slot.update({ status: "Sending" });
    if (!sendLoopRunning && !failed) {
      await runSendLoop();
    }
  }

  const runSendLoop = async () => {
    if (sendLoopRunning) return;
    sendLoopRunning = true;
    const sendChannel = dc;
    const sendPc = pc;
    const sendGeneration = offerGen;
    let stopBurstRouteWatch = null;
    try {
      await awaitResumeCursor();
      const plan = planResumeSend(
        resumeCursor,
        files.map((f) => f.size),
      );
      const startI = plan.i;
      const startOff = plan.off;
      sent = plan.sent;
      schedulePaint();
      const sendIsAlive = () => !failed && dc === sendChannel;
      if (!sendIsAlive()) throw new Error("transfer aborted");
      if (peerFlowControl) {
        sendCredit = createSendCredit({ sessionId, initialConsumed: plan.sent, totalBytes: total });
        if (earlyCredit) {
          sendCredit.accept(earlyCredit);
          earlyCredit = null;
        }
        await sendCredit.waitForCredit(1);
        if (!sendIsAlive()) throw new Error("transfer aborted");
      }
      const payloadCredit = sendCredit;
      // The receiver acknowledges per write batch, so a confirmed 256 KiB
      // batch is what keeps each release of the outstanding limit small.
      const receiveBatchConfirmed = negotiatedSendBurstLimitBytes === NEGOTIATED_SEND_BURST_LIMIT_BYTES;
      if (limitSendBurst === true && payloadCredit && isNativeSendAdmissionSize(total - plan.sent) &&
          receiveBatchConfirmed &&
          hasChromiumBrand(navigator.userAgentData)) {
        stopBurstRouteWatch = observeSendBurstRoute(sendPc, payloadCredit);
        stopSendBurstRouteWatch = stopBurstRouteWatch;
        if (stopBurstRouteWatch) {
          const route = await readSendRouteClass(sendPc, { allowUdp: true });
          if (!sendIsAlive()) throw new Error("transfer aborted");
          const unchanged = pc === sendPc && offerGen === sendGeneration && sendCredit === payloadCredit &&
            !iceRestartInFlight && !awaitingRestartAnswer && !pendingRemoteDescriptions.has(sendPc);
          // Low latency keeps the fixed limit it was measured with. A relayed
          // or long round-trip route starts at 1 MiB and grows only while
          // that buys throughput; with 1 MiB acknowledgements it still
          // discarded on send, so it needs the confirmed batch.
          const installed = unchanged && (
            route === "low-latency" ? payloadCredit.setMaximumOutstandingBytes(negotiatedSendBurstLimitBytes)
              : route === "wide-area" ? payloadCredit.setAdaptiveOutstandingBytes(SEND_BURST_LIMIT_BYTES)
                : false);
          if (!installed) stopBurstRouteWatch();
        }
      }

      const laneRoute = negotiatedLanes > 0 && payloadCredit && laneRoutes !== "off" && chunkSize > LANE_HEADER_BYTES
        ? await readLaneRoute(sendPc, { allowRelay: laneRoutes === "any" }) : false;
      if (!sendIsAlive()) throw new Error("transfer aborted");

      for (let i = startI; i < files.length; i++) {
        if (!sendIsAlive()) throw new Error("transfer aborted");
        if (sendChannel.readyState !== "open") {
          throw new Error("channel closed mid-transfer");
        }
        if (i > startI) sendChannel.send(NEXT_FILE_MARKER);
        const file = files[i];
        const initialOffset = i === startI ? Math.min(startOff, file.size) : 0;
        const onSent = (length) => {
          sent += length;
          if (watchdog) watchdog.noteProgress();
          schedulePaint();
        };
        const extraLanes = laneRoute ? laneCountFor(file.size - initialOffset, negotiatedLanes) : 0;
        if (extraLanes === 0) {
          await sendFilePayload(file, {
            channel: sendChannel,
            credit: payloadCredit,
            offset: initialOffset,
            getChunkSize: () => chunkSize,
            bufferedHigh: BUFFERED_HIGH,
            waitForDrain: () => waitForDrain(sendChannel, {
              onProgress: schedulePaint,
              isAlive: () => sendIsAlive() && sendChannel.readyState === "open",
              ackedBytes: () => recvAckedBytes,
            }),
            isAlive: sendIsAlive,
            onSent,
          });
          continue;
        }
        // A large file on a wide-area route: its payload is framed with
        // stream offsets and spread over the primary channel and the extra
        // lanes. The receiver puts it back in order, so everything around
        // this section (markers, credit, resume) reads as before.
        if (!laneScheduler) {
          const scheduler = createLaneScheduler({ primary: sendChannel, getConsumed: () => payloadCredit.consumed });
          laneScheduler = scheduler;
          sendLanes = createSendLanes({
            count: extraLanes,
            configuration: sendPc.getConfiguration(),
            sendControl: (message) => {
              if (sendChannel.readyState === "open") sendChannel.send(encodeLaneControl(message));
            },
            onOpen: (id, channel) => scheduler.addLane(id, channel),
            onClosed: (id) => scheduler.removeLane(id),
          });
          laneTimer = setInterval(() => scheduler.tick(), 100);
          // Let the lane offers reach the primary channel before the payload
          // does: each waits at most a few hundred milliseconds for its
          // candidates, and behind a megabyte of payload on a slow route
          // they would wait seconds.
          await sendLanes.ready;
          if (!sendIsAlive()) throw new Error("transfer aborted");
          if (sendChannel.readyState !== "open") throw new Error("channel closed mid-transfer");
        }
        const scheduler = laneScheduler;
        // Each lane is bounded on its own by the scheduler; one limit for
        // the whole transfer (sized for a single connection) would leave
        // most lanes idle.
        payloadCredit.disableSoftLimit();
        sendChannel.send(encodeLaneControl({ t: "begin", at: sent }));
        scheduler.begin(sent);
        let consumedMark = payloadCredit.consumed;
        let consumedAt = Date.now();
        await sendFilePayload(file, {
          channel: scheduler.channel,
          credit: payloadCredit,
          offset: initialOffset,
          getChunkSize: () => chunkSize - LANE_HEADER_BYTES,
          bufferedHigh: scheduler.bufferedHigh,
          waitForDrain: async () => {
            await scheduler.waitForRoom();
            if (!sendIsAlive()) throw new Error("transfer aborted");
            if (sendChannel.readyState !== "open" || scheduler.stuck) throw new Error("channel closed mid-transfer");
            const consumed = payloadCredit.consumed;
            if (consumed !== consumedMark) {
              consumedMark = consumed;
              consumedAt = Date.now();
            } else if (Date.now() - consumedAt > STALL_TIMEOUT_MS) {
              throw new Error(STALL_FAILURE);
            }
            schedulePaint();
          },
          isAlive: sendIsAlive,
          onSent,
        });
        // Nothing of this section may follow its `end` on the primary.
        scheduler.end();
        sendChannel.send(encodeLaneControl({ t: "end", at: sent }));
      }

      await finishSending(sendChannel, {
        eofMarker: EOF_MARKER,
        doneMarker: DONE_MARKER,
        timeoutMs: DONE_TIMEOUT_MS,
        isAlive: sendIsAlive,
        onProgress: schedulePaint,
      });

      slot.update({ status: "Done", sent: total });
      cleanup();
    } catch (e) {
      sendLoopRunning = false;
      if (!failed && dc !== sendChannel) {
        if (resumeInFlight) return;
        if (dc.readyState === "open") {
          await runSendLoop();
          return;
        }
      }
      if (!failed && isResumeableFailure(e) && tryBeginResume(e)) return;
      throw e;
    } finally {
      stopBurstRouteWatch?.();
      if (stopSendBurstRouteWatch === stopBurstRouteWatch) stopSendBurstRouteWatch = null;
      closeLanes();
      sendLoopRunning = false;
    }
  };

  try {
    // Decide the offer strategy from the recipient's advertised capability,
    // concurrently with ICE gathering so the lookup adds no latency to the
    // common (trickle) path. A trickle-capable recipient gets a half-trickle
    // offer published on the first host candidate; an unknown/legacy one gets
    // a complete offer with every candidate embedded, since it never
    // subscribes for trickled candidates.
    const capabilityPromise = signaling.probeCaps(targetCode);
    await pc.setLocalDescription(await pc.createOffer());
    const caps = await capabilityPromise;
    if (failed) return;
    const targetTrickle = caps.trickle === true;
    peerResumeCapable = caps.resume === true;
    if (shouldRequestReceiveBatch({
      enabled: preferReceiveBatch === true && limitSendBurst === true && hasChromiumBrand(navigator.userAgentData),
      initialTcpPreference,
      trickle: targetTrickle, resume: peerResumeCapable,
      forceRelay: RTC_CONFIG.iceTransportPolicy === "relay", totalBytes: total,
    })) requestedReceiveBatchBytes = NEGOTIATED_RECEIVE_BATCH_BYTES;
    // Parallel lanes are asked for whenever the send is large enough; they
    // are only opened once the route turns out to be a wide-area one.
    if (laneRoutes !== "off" && !lanesDisabledLocally() && targetTrickle && peerResumeCapable && total >= LANE_MIN_BYTES &&
        (laneRoutes === "any" || RTC_CONFIG.iceTransportPolicy !== "relay")) requestedLanes = LANE_MAX_EXTRA;
    if (shouldPreferInitialTcp({ enabled: preferInitialTcp, trickle: targetTrickle,
      resume: peerResumeCapable, forceRelay: RTC_CONFIG.iceTransportPolicy === "relay", totalBytes: total })) {
      const initialPc = pc;
      const initialGeneration = offerGen;
      const current = () => pc === initialPc && offerGen === initialGeneration && !failed && !resumeInFlight;
      initialTcpCandidates = createInitialTcpCandidates({
        onLocalCandidate: candidate => {
          if (!current()) return;
          try {
            if (canTrickle) publishCandidate(candidate);
            else localCandidates.push(candidate);
          } catch (error) { fail(error); }
        },
        onRemoteCandidate: candidate => { if (current()) void receiveRemoteCandidate(candidate).catch(fail); },
      });
    }
    if (targetTrickle) {
      await Promise.race([firstHostCandidate, sleep(HALF_TRICKLE_MS)]);
    } else if (pc.iceGatheringState !== "complete") {
      await Promise.race([gatheringComplete, sleep(GATHER_COMPLETE_MS)]);
    }

    // Stamp the offer once, immediately before its first publish attempt.
    // Every republish carries this same absolute deadline; a throttled
    // background interval can never extend the receiver's Accept window.
    const firstPublishAt = Date.now();
    const fixedDeadline = createFixedOfferDeadline(
      firstPublishAt,
      ANSWER_WAIT_MS,
    );
    offerDeadline = fixedDeadline.deadlineMs;
    offerExpiresAt = serverIso(fixedDeadline.deadlineMs);
    offerPayload = JSON.stringify({
      offer: initialTcpCandidates
        ? { type: pc.localDescription.type, sdp: initialTcpCandidates.filterSdp(pc.localDescription.sdp, { local: true }) }
        : pc.localDescription,
      sessionId,
      fromCode: ownCode,
      // A text or link (snippet.js) says so; files keep the old shape.
      files: files.map((f) => (f.filesterKind ? { name: f.name, size: f.size, kind: f.filesterKind } : { name: f.name, size: f.size })),
      trickle: targetTrickle,
      resume: true,
      flowControl: 1,
      ...(requestedReceiveBatchBytes == null ? {} : { receiveBatchBytes: requestedReceiveBatchBytes }),
        ...(requestedLanes == null ? {} : { lanes: requestedLanes, laneProtocol: LANE_PROTOCOL }),
      expiresAt: offerExpiresAt,
    });
    const publishOffer = () => {
      if (
        failed ||
        initialAnswerReceived ||
        pc.currentRemoteDescription ||
        offerClosedSent ||
        isOfferDeadlineExpired(offerDeadline, Date.now())
      ) {
        return false;
      }
      try {
        return signaling.publish(targetChannel, offerPayload);
      } catch (_) {
        return false;
      }
    };
    offerStarted = true;
    unansweredOfferClosers.add(publishOfferClosed);
    publishOffer();
    offerTimer = setInterval(() => {
      if (
        failed ||
        initialAnswerReceived ||
        pc.currentRemoteDescription ||
        offerClosedSent
      ) {
        clearInterval(offerTimer);
        offerTimer = null;
        return;
      }
      if (isOfferDeadlineExpired(offerDeadline, Date.now())) {
        fail(new Error("recipient didn’t accept in time"));
        return;
      }
      publishOffer();
    }, OFFER_REPUBLISH_MS);
    slot.update({ status: "Waiting for device…" });
    // Accept window — independent of ICE/TURN. A slow tap on Accept
    // must not be reported as "networks that block P2P".
    const expireUnansweredOffer = () => {
      answerTimer = null;
      if (failed || initialAnswerReceived || pc.currentRemoteDescription) return;
      const remaining = offerDeadline - Date.now();
      // setTimeout may wake fractionally early; preserve the same deadline
      // rather than replacing it with a fresh ANSWER_WAIT_MS window.
      if (remaining > 0) {
        answerTimer = setTimeout(expireUnansweredOffer, remaining);
        return;
      }
      fail(new Error("recipient didn’t accept in time"));
    };
    answerTimer = setTimeout(
      expireUnansweredOffer,
      Math.max(0, offerDeadline - Date.now()),
    );

    // The watchdog owns the connect verdict (including the relay stages'
    // extended windows); this promise only ever rejects through fail().
    await dcOpenPromise;
    slot.update({ status: "Sending" });
    await runSendLoop();
    if (resumeInFlight) return;
    if (failed) {
      signaling.removeEventListener("message", onMessage);
      return;
    }
  } catch (e) {
    if (!resumeInFlight) {
      signaling.removeEventListener("message", onMessage);
      fail(e);
    }
    return;
  }
  signaling.removeEventListener("message", onMessage);
}
