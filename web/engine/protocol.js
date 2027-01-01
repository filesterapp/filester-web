// SPDX-License-Identifier: AGPL-3.0-only

// What both sides share: wire markers, limits and timeouts, small SDP and ICE
// helpers, and the watchdog that decides when a connection has failed.

import { isDataChannelDeath, shouldFailMidTransferGrace } from "./mid_transfer.js";

export const NEXT_FILE_MARKER = "__FILESTER_NEXT__";
export const EOF_MARKER = "__FILESTER_EOF__";
export const DONE_MARKER = "__FILESTER_DONE__";
// LEGACY integrity-trailer prefix: old senders emit a text frame
// `${HASH_MARKER_PREFIX}<hex>` after each file's last binary chunk. Hashing
// is gone — the prefix survives only so the receiver can
// swallow trailers from old senders harmlessly. 
export const HASH_MARKER_PREFIX = "__FILESTER_HASH__";
// The *ceiling* data-channel message size. Fewer, larger messages cut
// per-message overhead. The actual send size is clamped per peer to the
// negotiated a=max-message-size (see effectiveChunkSize) and falls back to
// 64 KiB when absent, so it never over-sends.
export const CHUNK_SIZE = 256 * 1024;
// The historical 16 KiB message size, kept as a documented reference point.
// effectiveChunkSize never yields a value below this unless the peer's own
// negotiated max is smaller, in which case correctness wins and we honour it.
export const MIN_CHUNK_SIZE = 16 * 1024;
// RFC 8841 default when a remote SDP omits a=max-message-size.
export const DEFAULT_SCTP_MAX_MESSAGE = 64 * 1024;
// 8 MiB high-water mark, deliberately well under libwebrtc's ~16 MB SCTP
// send-buffer cap. At the old 16 MiB mark a network stall could push the
// buffer to the hard cap, where chunks are silently dropped → a corrupt file
// with no error. 8 MiB leaves headroom for one full write burst.
export const BUFFERED_HIGH = 8 * 1024 * 1024;
export const BUFFERED_LOW = 4 * 1024 * 1024;
export const DONE_TIMEOUT_MS = 60_000;
/** Longest a finished receiver keeps the connection for its DONE to arrive. */
export const CONFIRM_LINGER_MS = 2_000;

/** Resolves when the other side has closed `channel`, or after `ms`. */
export function peerClosed(channel, ms) {
  return new Promise((resolve) => {
    if (channel.readyState !== "open") {
      resolve();
      return;
    }
    const timer = setTimeout(resolve, ms);
    const left = () => {
      clearTimeout(timer);
      resolve();
    };
    channel.addEventListener("closing", left, { once: true });
    channel.addEventListener("close", left, { once: true });
  });
}

/// The send chunk size against a peer that negotiated `remoteMax` as its SCTP
/// max message size: the smaller of our CHUNK_SIZE ceiling and the peer's max,
/// so we never exceed what the peer accepts (exceeding it tears the channel
/// down). A non-positive/unknown `remoteMax` uses the ceiling. There is no
/// round-up floor — min(remoteMax, ceiling) is already >= MIN_CHUNK_SIZE
/// whenever remoteMax is, so the old floor branch could never fire.
export function effectiveChunkSize(remoteMax) {
  if (!remoteMax || remoteMax <= 0) return CHUNK_SIZE;
  return remoteMax < CHUNK_SIZE ? remoteMax : CHUNK_SIZE;
}

/// Parse `a=max-message-size:<N>` from an SDP, falling back to the RFC 8841
/// default when the attribute is absent or unparseable.
export function parseSdpMaxMessageSize(sdp) {
  const m = /a=max-message-size:(\d+)/.exec(sdp || "");
  if (!m) return DEFAULT_SCTP_MAX_MESSAGE;
  const n = parseInt(m[1], 10);
  return Number.isNaN(n) ? DEFAULT_SCTP_MAX_MESSAGE : n;
}

/// Pick the send chunk size from a remote SDP's negotiated max-message-size.
/// Parsing the SDP is deterministic the moment the answer is applied, unlike
/// pc.sctp.maxMessageSize which is often not yet populated.
export function chunkSizeForRemoteSdp(sdp) {
  return effectiveChunkSize(parseSdpMaxMessageSize(sdp));
}

// Two healthy STUN servers in different operator networks give
// srflx-gathering redundancy (one dead/slow endpoint can't dominate); the
// list is kept short so gathering stays fast and a dead server cannot stall
// the handshake.
export const ICE_SERVERS = [
  { urls: "stun:stun.cloudflare.com:3478" },
  { urls: "stun:stun.l.google.com:19302" },
];

export const RTC_CONFIG = {
  iceServers: ICE_SERVERS,
  // 1 pre-gathers candidates before setLocalDescription to shave setup
  // latency; more than a small pool is wasted work (W3C guidance).
  iceCandidatePoolSize: 1,
  bundlePolicy: "max-bundle",
};

export const HALF_TRICKLE_MS = 250;
// Upper bound on the complete-offer/answer gather wait for legacy (non-trickle)
// peers. Bounded so a dead/slow STUN server can't hang the handshake; we
// publish whatever we have when it elapses.
export const GATHER_COMPLETE_MS = 4_000;
// Phase 1 — direct P2P (STUN/host/srflx). No TURN in the peer connection
// until this window elapses without a data-channel open. The ICE pair probe
// (ICE_PAIR_PROBE_*) can cut this short when getStats shows no viable pairs.
export const CONNECT_TIMEOUT_MS = 12_000;
// Early-P2P-dead probe.
export const ICE_PAIR_PROBE_INTERVAL_MS = 1_000;
export const ICE_PAIR_PROBE_SETTLE_MS = 2_000;
export const ICE_PAIR_DEAD_STREAK_NEEDED = 3;
// Checks a still-checking pair must have sent, none answered and none
// received from the other side, before it counts as dead. When nothing
// answers (a firewall, or macOS Local Network privacy blocking a browser)
// ICE keeps such pairs "in-progress" and never marks them "failed"; a live
// path answers within one round trip.
export const ICE_PAIR_UNANSWERED_REQUESTS = 5;
// Backstop for the per-pair rule: once the probe has run this long and not
// one pair has had a single response, direct is given up whatever the
// pairs' other counters say. The per-pair rule keeps a pair alive while the
// other side's checks reach us, and keeps new pairs alive until they have
// sent enough checks, so between two mobile networks it may never fire.
// A path that works answers within a
// round trip, so a healthy one is never near this.
export const ICE_NO_RESPONSE_MS = 4_000;

const statCount = (raw) => {
  if (typeof raw === "number") return Number.isFinite(raw) ? Math.trunc(raw) : null;
  if (typeof raw === "string" && /^\s*\d+\s*$/.test(raw)) return parseInt(raw, 10);
  return null;
};

/**
 * Whether one candidate-pair stats entry counts as dead: explicitly
 * "failed", or still checking ("in-progress"/"waiting") with at least
 * ICE_PAIR_UNANSWERED_REQUESTS checks sent, no response and no check
 * received. Missing or unreadable counters count as alive (fail open).
 */
export function icePairLooksDead(pair) {
  const state = String(pair?.state || "").toLowerCase();
  if (state === "failed") return true;
  if (state !== "in-progress" && state !== "inprogress" && state !== "waiting") return false;
  const sent = statCount(pair.requestsSent);
  const answered = statCount(pair.responsesReceived);
  const received = statCount(pair.requestsReceived);
  if (sent === null || answered === null || received === null) return false;
  return sent >= ICE_PAIR_UNANSWERED_REQUESTS && answered === 0 && received === 0;
}

/**
 * Classify getStats for the early-TURN probe.
 * @param {RTCStatsReport} statsReport
 * @returns {"alive"|"allFailed"|"unknown"}
 *
 * "unknown" (no candidate-pair reports yet) must NOT advance the dead
 * streak — fail open so a slow gather cannot push a healthy LAN transfer
 * onto TURN.
 */
export function classifyIcePairs(statsReport) {
  let sawPair = false;
  for (const r of statsReport.values()) {
    if (r.type !== "candidate-pair") continue;
    sawPair = true;
    // Fail OPEN: only explicit "failed", or a checking pair whose counters
    // prove nobody answers, is dead. Unknown/missing/cancelled must not
    // escalate a healthy path to TURN.
    if (!icePairLooksDead(r)) return "alive";
  }
  return sawPair ? "allFailed" : "unknown";
}

/**
 * Whether no candidate pair has had a single response to its checks while
 * at least one has sent ICE_PAIR_UNANSWERED_REQUESTS of them. A succeeded
 * pair, any response, or an unreadable counter means no (fail open). Used
 * with ICE_NO_RESPONSE_MS by the early-TURN probe.
 * @param {RTCStatsReport} statsReport
 */
export function icePairsNeverAnswered(statsReport) {
  let mostSent = 0;
  for (const r of statsReport.values()) {
    if (r.type !== "candidate-pair") continue;
    if (String(r.state || "").toLowerCase() === "succeeded") return false;
    const sent = statCount(r.requestsSent);
    const answered = statCount(r.responsesReceived);
    if (sent === null || answered === null || answered > 0) return false;
    mostSent = Math.max(mostSent, sent);
  }
  return mostSent >= ICE_PAIR_UNANSWERED_REQUESTS;
}

/** @param {RTCStatsReport} statsReport */
export function icePairsLookAlive(statsReport) {
  return classifyIcePairs(statsReport) === "alive";
}
// How long the web sender waits for the recipient to Accept before giving
// up. Separate from CONNECT_TIMEOUT_MS: the ICE/TURN watchdog must NOT
// run during this window, or a slow Accept is misreported as "networks
// that block P2P" and TURN never starts (no answer → no renegotiation).
export const ANSWER_WAIT_MS = 120_000;
// Extra window granted per relay stage after a failed direct connect —
// covers the credential fetch, the ICE-restart round trip, and the relay
// allocation.
export const TURN_FALLBACK_MS = 15_000;
// Grace window for an ICE failure AFTER the data channel opened. A
// mid-transfer failure is recoverable — the offerer drives an ICE restart
// that the receiver now answers — so don't fail instantly; but without a
// bound a peer that never recovers would hang the UI on "Receiving"
// forever.
export const ICE_FAILED_GRACE_MS = 12_000;
// Debounce before the offerer kicks an ICE restart on a mid-transfer
// "disconnected". Browsers fire transient disconnected on a single missed
// consent check that self-heals in 1-3s; restarting immediately churns
// renegotiation for nothing. The grace verdict above is armed right away —
// only the restart waits.
export const ICE_DISCONNECT_RESTART_DEBOUNCE_MS = 2_500;
// Mid-transfer stall watchdog: if the SCTP send
// buffer makes no drain progress for this long while the sender is blocked
// on backpressure, a resume-capable peer reconnects instead of failing.
// 60s matches the web download first-pull window (DOWNLOAD_FIRST_PULL_MS).
export const STALL_TIMEOUT_MS = 60_000;
// How long a parked receiver waits for the sender's resume offer before
// giving up. The sender needs at
// most MAX_RESUME_ATTEMPTS × (backoff + connect + relay) ≈ 90s to exhaust its
// retries, so this bounds the wait without killing a recoverable transfer.
export const RESUME_OFFER_WAIT_MS = 120_000;
// How often a resume-capable receiver reports its flushed offset while bytes
// are landing. This is the
// transfer's real health check: it rides the data channel, so it shares fate
// with the bytes, and an advancing offset proves the far application is still
// writing. bufferedAmount alone cannot tell a dead peer from one whose SCTP
// receive window is pinned at zero by slow storage.
export const RESUME_PROGRESS_INTERVAL_MS = 3_000;
export const DIRECT_P2P_FAILURE =
  "couldn’t connect directly — you may be on networks that block P2P";
export const STALL_FAILURE =
  "transfer stalled — the receiver stopped accepting data";

export const fmtBytes = (b) => {
  if (b <= 0) return "0 B";
  const u = ["B", "KB", "MB", "GB", "TB"];
  let i = 0, n = b;
  while (n >= 1024 && i < u.length - 1) { n /= 1024; i++; }
  return `${i === 0 ? n.toFixed(0) : n.toFixed(1)} ${u[i]}`;
};

export const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export function candidatePayload(candidate) {
  if (!candidate || !candidate.candidate) return null;
  return {
    candidate: candidate.candidate,
    sdpMid: candidate.sdpMid,
    sdpMLineIndex: candidate.sdpMLineIndex,
    usernameFragment: candidate.usernameFragment,
  };
}

// Connect-verdict watchdog. `rearm(ms)` extends the window — the relay
// fallback machinery uses it so each restart stage gets its own budget.
// `onDirectFailure`, when provided, gets first refusal on every would-be
// failure (window expiry or iceConnectionState=failed before the channel
// opened): returning true means "a fallback stage is now in flight, a new
// window is armed — don't fail". libwebrtc often reports the ORIGINAL
// checks as failed mid-fallback, so while a window is armed the timer owns
// the verdict.
//
// `onEstablishedFailure` is invoked once when a previously-open data
// channel's path dies (ICE or connectionState → failed). The offerer uses
// it to drive an ICE restart; recovery to connected/completed cancels the
// grace fail. connectionState is watched too: some middleboxes keep ICE
// "connected" while DTLS/SCTP fails, and a mid-transfer path drop often
// surfaces on connectionState first — callers must NOT fail those as
// DIRECT_P2P_FAILURE (see sender.js history).
export function wireIceWatchdog({
  pc,
  dcRef,
  timeoutMs = CONNECT_TIMEOUT_MS,
  // When false, the connect window is NOT armed until the caller invokes
  // rearm() — used by the web sender so the answer-wait does not burn the
  // ICE/TURN budget (and so a slow Accept isn't labeled "block P2P").
  armed = true,
  fail,
  onDirectFailure,
  onEstablishedFailure,
}) {
  let timer = null;
  let graceTimer = null;
  let cancelled = false;
  // Last data-channel activity (bytes in or out). ICE "disconnected" is not
  // a transfer death while SCTP is still delivering — see noteProgress.
  let lastProgressAt = 0;
  // False until the first rearm() — web sender leaves the watchdog idle
  // during "Waiting for device…", and a spurious path-'failed' in that
  // phase must not surface DIRECT_P2P_FAILURE.
  let hasArmed = false;
  // getStats candidate-pair probe: short-circuit the direct window when
  // ICE has no non-failed pairs (LAN host↔host still looks alive).
  let pairProbeTimer = null;
  let pairProbeArmedAt = 0;
  let pairDeadStreak = 0;
  let pairEscalated = false;
  const stopPairProbe = () => {
    if (pairProbeTimer) clearInterval(pairProbeTimer);
    pairProbeTimer = null;
    pairDeadStreak = 0;
    pairProbeArmedAt = 0;
  };
  const startPairProbe = () => {
    if (cancelled || everOpened || pairEscalated) return;
    stopPairProbe();
    pairProbeArmedAt = Date.now();
    pairDeadStreak = 0;
    pairProbeTimer = setInterval(async () => {
      if (cancelled || everOpened || pairEscalated) {
        stopPairProbe();
        return;
      }
      if (Date.now() - pairProbeArmedAt < ICE_PAIR_PROBE_SETTLE_MS) return;
      try {
        const report = await pc.getStats();
        if (cancelled || everOpened || pairEscalated) {
          stopPairProbe();
          return;
        }
        // Nothing answered for ICE_NO_RESPONSE_MS: give up on direct now,
        // whatever the per-pair verdict.
        const silent = Date.now() - pairProbeArmedAt >= ICE_NO_RESPONSE_MS &&
          icePairsNeverAnswered(report);
        if (!silent) {
          const verdict = classifyIcePairs(report);
          if (verdict === "alive") {
            pairDeadStreak = 0;
            return;
          }
          // Fail open: no pairs yet is not "all failed".
          if (verdict !== "allFailed") return;
          pairDeadStreak += 1;
          if (pairDeadStreak < ICE_PAIR_DEAD_STREAK_NEEDED) return;
        }
        pairEscalated = true;
        stopPairProbe();
        if (askDirectFailure(false)) return;
      } catch (_) {
        /* getStats flaky on teardown — 12s backstop remains */
      }
    }, ICE_PAIR_PROBE_INTERVAL_MS);
  };
  // Latched the first time the data channel reaches "open" (watchDc below).
  // A LIVE readyState check cannot distinguish "handshake never landed" from
  // "the channel opened and then died": on a graceful remote teardown (peer
  // app closed/crashed mid-transfer, its pc.close() delivers close_notify)
  // the dc closes within milliseconds while ICE stays "connected" for
  // another 15-30s of consent expiry — so by the time a path event fires,
  // readyState is already "closed" and the handshake-failure machinery would
  // burn relay stages on a dead channel and mislabel the loss as
  // DIRECT_P2P_FAILURE.
  let everOpened = false;
  const dcOpen = () => {
    const dc = typeof dcRef === "function" ? dcRef() : dcRef;
    const open = !!(dc && dc.readyState === "open");
    if (open) everOpened = true; // belt — watchDc is the primary latch
    return open;
  };
  // onDirectFailure({ allowEscalate }) :
  //   allowEscalate:false (path failed while a window is still armed) —
  //     start stage 0→1 immediately, but do NOT burn stage 2 on a stale
  //     'failed' from the original direct checks mid-fallback.
  //   allowEscalate:true (window expired) — advance to the next stage,
  //     including escalation.
  const askDirectFailure = (allowEscalate) => {
    const handled = !!(onDirectFailure && onDirectFailure({ allowEscalate }));
    if (handled) {
      pairEscalated = true;
      stopPairProbe();
    }
    return handled;
  };
  const expire = () => {
    timer = null;
    if (cancelled || dcOpen()) return;
    if (everOpened) {
      // The channel was open once — this is a mid-transfer death, not a
      // connect failure. (Normally the "close" listener in watchDc fails
      // first; this covers a channel that wedged without ever closing.)
      fail(new Error("the connection dropped mid-transfer"));
      return;
    }
    if (askDirectFailure(true)) return;
    fail(new Error(DIRECT_P2P_FAILURE));
  };
  const rearm = (ms) => {
    if (cancelled) return;
    hasArmed = true;
    clearTimeout(timer);
    timer = setTimeout(expire, ms);
    // Probe only during the initial direct window — not TURN stages.
    if (!pairEscalated && !everOpened) startPairProbe();
  };
  const clearConnectTimer = () => {
    clearTimeout(timer);
    timer = null;
  };
  const clearGrace = () => {
    clearTimeout(graceTimer);
    graceTimer = null;
  };
  const pathRecovered = () => {
    const ice = pc.iceConnectionState;
    const conn = pc.connectionState;
    return (
      ice === "connected" ||
      ice === "completed" ||
      conn === "connected"
    );
  };
  const noteProgress = () => {
    lastProgressAt = Date.now();
  };
  // Shared ICE-grace expiry: fail only when the path is still down AND
  // SCTP has gone quiet. A live receive (phone still sending) must not
  // be killed because Chrome sat in iceConnectionState=disconnected.
  const onGraceExpired = () => {
    graceTimer = null;
    if (
      !shouldFailMidTransferGrace({
        cancelled,
        pathRecovered: pathRecovered(),
        dcOpen: dcOpen(),
        lastProgressAt,
        now: Date.now(),
        graceMs: ICE_FAILED_GRACE_MS,
      })
    ) {
      if (!cancelled && !pathRecovered()) {
        graceTimer = setTimeout(onGraceExpired, ICE_FAILED_GRACE_MS);
      }
      return;
    }
    fail(new Error("the connection dropped mid-transfer"));
  };
  // Shared verdict for iceConnectionState=failed AND connectionState=failed.
  const onPathFailed = () => {
    if (cancelled) return;
    if (everOpened && !dcOpen()) {
      // Once-open channel is now closing/closed — terminal per spec: an ICE
      // restart re-paths the transport but can never revive the SCTP
      // stream, so relay stages and grace windows would be pure waste. Fail
      // with the honest mid-transfer message immediately. (The watchDc
      // "close" listener usually beats this; belt-and-braces.)
      fail(new Error("the connection dropped mid-transfer"));
      return;
    }
    if (dcOpen()) {
      // Established-then-failed: let the offerer restart ICE once, then
      // grace-fail with mid-transfer copy — never the "couldn't connect"
      // message (that implies the handshake never landed). The grace
      // re-arms itself while chunks are still arriving.
      if (!graceTimer) {
        if (onEstablishedFailure) {
          try { onEstablishedFailure(); } catch (_) { /* restart best-effort */ }
        }
        graceTimer = setTimeout(onGraceExpired, ICE_FAILED_GRACE_MS);
      }
      return;
    }
    // Start TURN as soon as the direct path is dead — don't sit on the
    // remainder of the 12s direct window. Escalation stays timer-owned
    // (allowEscalate:false while a window is armed) so a stale 'failed'
    // from the original checks can't burn stage 2 mid-fallback.
    if (askDirectFailure(false)) return;
    if (timer) return;
    // Still in the pre-answer idle phase (armed:false) — ignore.
    if (!hasArmed) return;
    fail(new Error(DIRECT_P2P_FAILURE));
  };
  // ICE "disconnected" mid-transfer: often transient (a missed consent check
  // that self-heals in 1-3s), but Chrome can also sit in it indefinitely
  // without ever reaching "failed" — so arm the same grace verdict as a hard
  // failure NOW, and kick the offerer's ICE restart only if we're still down
  // after a short debounce. Gated on everOpened: during the handshake,
  // "disconnected" is the connect window's problem, and a restart here would
  // bump the offer generation mid-TURN-staging.
  const onPathDisconnected = () => {
    if (cancelled || !everOpened || graceTimer) return;
    graceTimer = setTimeout(onGraceExpired, ICE_FAILED_GRACE_MS);
    if (onEstablishedFailure) {
      setTimeout(() => {
        // Still armed and still down after the debounce → restart.
        if (cancelled || !graceTimer || pathRecovered()) return;
        try { onEstablishedFailure(); } catch (_) { /* restart best-effort */ }
      }, ICE_DISCONNECT_RESTART_DEBOUNCE_MS);
    }
  };
  const onIceState = () => {
    const st = pc.iceConnectionState;
    if (st === "connected" || st === "completed") {
      // Do NOT clear the connect timer here. ICE "connected" is not a
      // connect verdict — a pair can report connected while DTLS/SCTP
      // never opens the data channel, and clearing the window would skip
      // TURN entirely. expire() no-ops once dcOpen(); we also clear on
      // the data-channel 'open' listener below.
      clearGrace();
    } else if (st === "disconnected") {
      onPathDisconnected();
    } else if (st === "failed") {
      onPathFailed();
    }
  };
  const onConnState = () => {
    const st = pc.connectionState;
    if (st === "connected") {
      clearGrace();
    } else if (st === "failed") {
      onPathFailed();
    }
  };
  const watchDc = (dc) => {
    if (!dc || dc.__filesterWatchdogBound) return;
    dc.__filesterWatchdogBound = true;
    const markOpened = () => {
      everOpened = true;
      clearConnectTimer();
      clearGrace();
      stopPairProbe();
    };
    if (dc.readyState === "open") markOpened();
    else dc.addEventListener("open", markOpened);
    // A channel that closes after opening can never reopen — fail fast with
    // the honest message the moment it dies. Without this, a remote teardown
    // leaves ICE "connected" for 15-30s while chunks stall, and if an ICE
    // restart then "recovers" the path, the grace timer is cancelled and
    // NOTHING ever fails — the transfer hangs forever on a dead SCTP stream.
    // Deliberate teardowns (Done / cancel / fail) cancel the watchdog before
    // closing the channel, so this never fires on the happy path.
    const onDead = (ev) => {
      if (!everOpened || cancelled) return;
      const dcNow = typeof dcRef === "function" ? dcRef() : dcRef;
      const state = dcNow && dcNow.readyState;
      // `error` while still "open" is not a death — Chrome/Safari fire it
      // on transient SCTP pressure. fail() would pc.close() a live
      // transfer and paint "dropped mid-transfer" while the phone is
      // still sending. Only a real close/closing is terminal.
      if (ev && ev.type === "error" && !isDataChannelDeath(state)) return;
      if (state === "open") return;
      fail(new Error("the connection dropped mid-transfer"));
    };
    dc.addEventListener("close", onDead);
    dc.addEventListener("error", onDead);
  };
  // Sender passes a live channel; receiver calls watchDc when ondatachannel
  // fires (dcRef is still null at wire time).
  watchDc(typeof dcRef === "function" ? dcRef() : dcRef);
  if (armed) rearm(timeoutMs);
  // addEventListener so callers can also listen (e.g. sender's dc-open
  // deadline) without clobbering this handler via on* assignment.
  pc.addEventListener("iceconnectionstatechange", onIceState);
  pc.addEventListener("connectionstatechange", onConnState);
  return {
    rearm,
    watchDc,
    noteProgress,
    cancel: () => {
      cancelled = true;
      clearConnectTimer();
      clearGrace();
      stopPairProbe();
      pc.removeEventListener("iceconnectionstatechange", onIceState);
      pc.removeEventListener("connectionstatechange", onConnState);
    },
  };
}
