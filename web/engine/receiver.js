// SPDX-License-Identifier: AGPL-3.0-only

// The receiving side of a transfer.
//
// An offer is only signaling data until the person accepts it: no peer
// connection exists before that, so an unwanted offer cannot make the
// browser reveal its addresses. After Accept the bytes go straight to the
// Downloads folder through a service worker, or to the browser's private
// storage (OPFS) first when the transfer has to be resumable, and to memory
// only where neither exists.

import { startSwDownload, supportsSwDownload } from "../sw-download.js";
import { DOWNLOAD_PAUSED, DOWNLOAD_STOPPED, PAUSE_STEPS, PAUSE_STEP_MS, canSaveDirectly, savesDirectly } from "./direct_save.js";
import { hasExtension, nameWithExtension } from "./file_ext.js";
import { LANE_PROTOCOL, createLaneReceiver, createReceiveLanes, encodeLaneControl, grantedLaneCount, lanesDisabledLocally } from "./lanes2.js";
import { createOpfsWriter } from "./opfs_writer.js";
import {
  CONFIRM_LINGER_MS, CONNECT_TIMEOUT_MS, DONE_MARKER, DONE_TIMEOUT_MS, EOF_MARKER, GATHER_COMPLETE_MS,
  HALF_TRICKLE_MS, HASH_MARKER_PREFIX, ICE_SERVERS, NEXT_FILE_MARKER, RESUME_OFFER_WAIT_MS,
  RESUME_PROGRESS_INTERVAL_MS, RTC_CONFIG, TURN_FALLBACK_MS,
  candidatePayload, fmtBytes, peerClosed, sleep, wireIceWatchdog,
} from "./protocol.js";
import { createReceiveWritePipeline } from "./receive_write_pipeline.js";
import { dropDelayMs, dropLater, sweepReceived } from "./received_store.js";
import { RESUME_MARKER_PREFIX, formatResumeMarker, resumeStoreName } from "./resume.js";
import { snippetOfferKind } from "./snippet.js";
import { RECEIVER_STORAGE_FULL, isStorageFull, storageFullNotice } from "./storage_full.js";
import { canSendTransferCredit, createReceiveCredit } from "./transfer_credit.js";

// Hands a received file to the browser as a download. The address streams
// from disk, so the bytes never re-enter the JS heap.
async function saveReceived(file, name, revokeMs) {
  const fullName = await downloadName(name, file);
  const url = URL.createObjectURL(file);
  const a = document.createElement("a");
  a.href = url;
  a.download = fullName;
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), revokeMs);
}

async function downloadName(name, blob) {
  if (hasExtension(name)) return name;
  try {
    return nameWithExtension(name, new Uint8Array(await blob.slice(0, 32).arrayBuffer()));
  } catch (_) {
    return name;
  }
}

class PreparedReceiver {
  constructor({ signaling, envelope, fromCode }) {
    this.signaling = signaling;
    this.envelope = envelope;
    this.fromCode = fromCode;
    this.sessionId = envelope.sessionId;
    this.fileMetas = envelope.files;
    // "text" / "link" when the offer is a text or link (snippet.js), held in
    // memory and shown instead of downloaded. Set by acceptOffer.
    this.snippetKind = null;
    this.pc = new RTCPeerConnection(RTC_CONFIG);
    this.dc = null;
    this.accepted = false;
    this.closed = false;
    this.resumeCapable = envelope.resume === true;
    this.flowControl = false;
    this.creditEligible = false;
    this.receiveBatchBytes = undefined;
    this.lanes = 0;
    this._closeLanes = null;
    this._rewireDataChannel = null;
    this._sendResumeCursor = null;
    this._parkWriters = null;
    this._bindWatchdog = null;
    this.watchdog = null; // set in _receive; rearmed on relay restart offers
    this.answerPayload = null;
    this.localCandidates = [];
    this.remoteCandidates = [];
    this.remoteDescriptionSet = false;
    this.appliedOfferGen = null;
    // Restart offers are broadcast events; handlers are not awaited by
    // EventTarget. Serialize stage 1/2 so their SDP transitions cannot
    // interleave on one RTCPeerConnection.
    this.offerChain = Promise.resolve();
    this.onMessage = (ev) => this._onSignal(ev);
    this.signaling.addEventListener("message", this.onMessage);
    this.signaling.subscribe(`session:${this.sessionId}`);
  }

  async prepare() {
    // Gate the answer strategy on the OFFERER's advertised capability. A
    // trickle-capable offerer subscribes for our candidates, so we can
    // half-trickle (publish the answer the moment the first host candidate
    // lands, then trickle the rest). A legacy offerer never processes
    // trickled candidates, so we must embed them all: wait for gathering to
    // finish (bounded) and publish a complete answer. The web client is
    // always trickle-capable, so our own answer always advertises trickle.
    const wantTrickle = this.envelope.trickle === true;
    let resolveFirstHost;
    const firstHost = new Promise((r) => { resolveFirstHost = r; });
    let resolveGathered;
    const gathered = new Promise((r) => { resolveGathered = r; });
    this.pc.onicegatheringstatechange = () => {
      if (this.pc.iceGatheringState === "complete") resolveGathered();
    };
    this.pc.onicecandidate = (ev) => {
      const c = candidatePayload(ev.candidate);
      if (!c) return;
      if (c.candidate && c.candidate.includes("typ host")) resolveFirstHost();
      if (this.accepted) this._publishCandidate(c);
      else this.localCandidates.push(c);
    };
    const channelPc = this.pc;
    if (!this._rewireDataChannel) {
      this.pc.ondatachannel = (ev) => {
        if (this.closed || this.pc !== channelPc) return;
        this.dc = ev.channel;
        this.dc.binaryType = "arraybuffer";
      };
    }
    await this.pc.setRemoteDescription(this.envelope.offer);
    this.remoteDescriptionSet = true;
    await this._flushRemoteCandidates();
    await this.pc.setLocalDescription(await this.pc.createAnswer());
    if (wantTrickle) {
      await Promise.race([firstHost, sleep(HALF_TRICKLE_MS)]);
    } else if (this.pc.iceGatheringState !== "complete") {
      await Promise.race([gathered, sleep(GATHER_COMPLETE_MS)]);
    }
    this.answerPayload = JSON.stringify({
      answer: this.pc.localDescription,
      sessionId: this.sessionId,
      trickle: true,
    });
    return this;
  }

  async accept({ dest, onInbound }) {
    await this._receive({ dest, onInbound });
    if (this.closed) return;
    if (!this.answerPayload) {
      try {
        await this.prepare();
      } catch (error) {
        // A cancel during prepare closes the connection under it; that is
        // a cancel, not a failure to show.
        if (this.closed) return;
        if (this._failReceive) this._failReceive(error);
        else this.close();
        return;
      }
      if (this.closed) return;
      // _receive armed the connect window before this answer existed (the
      // sink opens first now); ICE gets its full window from the answer on.
      if (this.watchdog) this.watchdog.rearm(CONNECT_TIMEOUT_MS);
    }
    this.accepted = true;
    if (this.flowControl) {
      this.answerPayload = JSON.stringify({ ...JSON.parse(this.answerPayload), flowControl: 1,
        ...(this.receiveBatchBytes === 256 * 1024 ? { receiveBatchBytes: this.receiveBatchBytes } : {}),
        ...(this.lanes > 0 ? { lanes: this.lanes, laneProtocol: LANE_PROTOCOL } : {}),
      });
    }
    this._publishAnswerAndCandidates();
  }

  decline() {
    this.signaling.publish(`session:${this.sessionId}`, JSON.stringify({
      rejected: true,
      sessionId: this.sessionId,
    }));
    this.close();
  }

  close() {
    if (this.closed) return;
    this.closed = true;
    if (this._abortReceive) this._abortReceive();
    if (this._closeLanes) this._closeLanes();
    if (this.watchdog) this.watchdog.cancel();
    this.signaling.removeEventListener("message", this.onMessage);
    this.signaling.unsubscribe(`session:${this.sessionId}`);
    try { this.dc && this.dc.close(); } catch (_) {}
    try { this.pc.close(); } catch (_) {}
  }

  _publishAnswerAndCandidates() {
    if (this.answerPayload) this.signaling.publish(`session:${this.sessionId}`, this.answerPayload);
    for (const c of this.localCandidates.splice(0)) this._publishCandidate(c);
  }

  _publishCandidate(candidate) {
    if (!this.accepted) {
      this.localCandidates.push(candidate);
      return;
    }
    this.signaling.publish(`session:${this.sessionId}`, JSON.stringify({
      candidate,
      sessionId: this.sessionId,
      from: "receiver",
    }));
  }

  async _onSignal(ev) {
    const m = ev.detail;
    if (!m || m.type !== "message" || m.ch !== `session:${this.sessionId}`) return;
    let env;
    try { env = JSON.parse(m.data); } catch (_) { return; }
    if (!env || env.sessionId !== this.sessionId) return;
    if (env.candidate && env.from !== "receiver") {
      if (!this.remoteDescriptionSet) this.remoteCandidates.push(env.candidate);
      else await this._addCandidate(env.candidate);
    }
    // Restart renegotiation: the initial offer arrived via the device
    // channel envelope, so any offer on the session channel is an ICE
    // restart — a mid-transfer recovery or the sender's TURN relay
    // fallback after a failed direct connect. Apply it and answer;
    // DTLS/SCTP and the data channel persist. We fetch no relay credentials
    // of our own here: usually the offerer's relay allocation is reachable
    // from any srflx candidate; when even srflx is blocked on OUR network,
    // the sender-granted `relayServers` below covers it.
    // The sender exhausted its retries. Fail now rather than sitting out the
    // RESUME_OFFER_WAIT_MS backstop with a partial file and no verdict.
    if (env.resumeAbandoned === true && this.accepted) {
      this.resumeCapable = false;
      if (this._failReceive) {
        this._failReceive(
          new Error("the sender could not reconnect — transfer incomplete"),
        );
      }
      return;
    }

    if (env.offer && env.resume && this.accepted) {
      this.resumeCapable = true;
      this.remoteDescriptionSet = false;
      this.offerChain = this.offerChain
        .then(() => this._applyResumeOffer(env))
        .catch((e) => {
          this.remoteDescriptionSet = !!(this.pc && this.pc.currentRemoteDescription);
          console.debug("resume offer queue failed", e);
        });
      return;
    }
    if (env.offer && env.restart && this.accepted) {
      // Drop stale/replayed restart offers: the broker replays retained
      // frames on resubscribe, and a slow stage-1 offer can land after the
      // stage-2 offer that superseded it. The sender tags offers with a
      // monotonic gen (the same one we echo on answers); untagged offers
      // (old sender) apply unguarded, as before.
      if (env.gen != null && this.appliedOfferGen != null &&
          env.gen <= this.appliedOfferGen) return;
      // Every relay-flagged offer re-arms the verdict window: stage 1
      // may be followed by stage 2 one full window later. Allow for both
      // windows so the answerer cannot fail while the
      // offerer is still advancing its relay stages.
      if (env.relay && this.watchdog) {
        this.watchdog.rearm(TURN_FALLBACK_MS * 2);
      }
      // Queue candidates from this generation immediately, even if a prior
      // restart is still awaiting setRemoteDescription/createAnswer.
      this.remoteDescriptionSet = false;
      this.offerChain = this.offerChain
        .then(() => this._applyRestartOffer(env))
        .catch((e) => {
          this.remoteDescriptionSet = !!this.pc.currentRemoteDescription;
          console.debug("restart offer queue failed", e);
        });
    }
  }

  async _applyRestartOffer(env) {
    if (this.closed || !this.accepted) return;
    // Authoritative generation check at execution time: an earlier queued
    // task may have applied a newer offer since _onSignal's cheap check.
    if (env.gen != null && this.appliedOfferGen != null &&
        env.gen <= this.appliedOfferGen) {
      this.remoteDescriptionSet = !!this.pc.currentRemoteDescription;
      return;
    }

    if (this.flowControl && !canSendTransferCredit({
      remoteSdp: env.offer.sdp, sessionId: this.sessionId,
    })) {
      this._failReceive(new Error("renegotiated message size cannot carry transfer credit"));
      return;
    }

    // Sender-granted relay access: a sender MAY attach its
    // already-fetched TURN tiers to a relay-flagged restart offer as
    // `relayServers` — an array of RTCIceServer objects
    // ({urls, username, credential}). Apply them BEFORE setRemoteDescription
    // so the restarted gather sees them and this side can allocate its own
    // relay candidates — the fix for a receiver network that blocks UDP
    // outright (where the offerer's allocation alone isn't enough).
    // Best-effort: a browser without live setConfiguration (older Firefox)
    // just keeps the STUN-only config, as before. Old senders never set the
    // key; old receivers ignore it — additive and backward-safe.
    if (env.relay && Array.isArray(env.relayServers) && env.relayServers.length) {
      try {
        if (typeof this.pc.setConfiguration !== "function") {
          throw new Error("live setConfiguration unsupported");
        }
        // Answerer keeps policy `all` + STUN baseline so srflx can pair
        // with the sender's relay when only one side allocates TURN.
        // (Sender stages still force iceTransportPolicy: relay.)
        await this.pc.setConfiguration({
          ...RTC_CONFIG,
          iceServers: [...ICE_SERVERS, ...env.relayServers],
        });
      } catch (e) {
        console.debug("sender-granted relay servers not applied", e);
      }
    }
    if (this.closed) return;
    try {
      this.remoteDescriptionSet = false;
      await this.pc.setRemoteDescription(env.offer);
      this.remoteDescriptionSet = true;
      if (env.gen != null) this.appliedOfferGen = env.gen;
      await this._flushRemoteCandidates();
      await this.pc.setLocalDescription(await this.pc.createAnswer());
      this.signaling.publish(`session:${this.sessionId}`, JSON.stringify({
        answer: this.pc.localDescription,
        sessionId: this.sessionId,
        trickle: true,
        ...(this.flowControl ? { flowControl: 1 } : {}),
        ...(this.flowControl && this.receiveBatchBytes === 256 * 1024 ? { receiveBatchBytes: this.receiveBatchBytes } : {}),
        ...(this.flowControl && this.lanes > 0 ? { lanes: this.lanes, laneProtocol: LANE_PROTOCOL } : {}),
        // Echo the offer's generation so the sender can drop a stale answer
        // (undefined when the offerer didn't tag generations — old peer).
        gen: env.gen,
      }));
    } catch (e) {
      this.remoteDescriptionSet = !!this.pc.currentRemoteDescription;
      console.debug("restart renegotiation failed", e);
    }
  }

  /// Byte-resume: replace the PeerConnection. A closed SCTP stream cannot
  /// be revived by ICE restart; the sender opens a new PC with the same
  /// sessionId and the receiver reports its flushed OPFS offset.
  async _applyResumeOffer(env) {
    if (this.closed || !this.accepted) return;
    this.resumeCapable = true;
    // The offer we were parked for arrived; re-arm only if this one dies too.
    if (this._cancelResumeWait) this._cancelResumeWait();
    if (this._parkWriters) {
      try {
        await this._parkWriters();
      } catch (error) {
        if (this._failReceive) this._failReceive(error);
        return;
      }
    }
    if (this.closed) return;
    this.flowControl = this.creditEligible && env.flowControl === 1 && canSendTransferCredit({
      remoteSdp: env.offer.sdp, sessionId: this.sessionId,
    });
    if (this.watchdog) {
      try { this.watchdog.cancel(); } catch (_) {}
      this.watchdog = null;
    }
    try { this.dc && this.dc.close(); } catch (_) {}
    try { this.pc.close(); } catch (_) {}

    this.pc = new RTCPeerConnection(RTC_CONFIG);
    this.dc = null;
    this.remoteDescriptionSet = false;
    this.localCandidates = [];

    this.pc.onicecandidate = (ev) => {
      const c = candidatePayload(ev.candidate);
      if (!c) return;
      this._publishCandidate(c);
    };
    const channelPc = this.pc;
    this.pc.ondatachannel = (ev) => {
      if (this.closed || this.pc !== channelPc) return;
      this.dc = ev.channel;
      if (this._rewireDataChannel) this._rewireDataChannel(ev.channel);
    };

    if (env.relay && Array.isArray(env.relayServers) && env.relayServers.length) {
      try {
        if (typeof this.pc.setConfiguration === "function") {
          await this.pc.setConfiguration({
            ...RTC_CONFIG,
            iceServers: [...ICE_SERVERS, ...env.relayServers],
          });
        }
      } catch (e) {
        console.debug("sender-granted relay servers not applied", e);
      }
    }
    if (this.closed) return;
    try {
      await this.pc.setRemoteDescription(env.offer);
      this.remoteDescriptionSet = true;
      if (env.gen != null) this.appliedOfferGen = env.gen;
      await this._flushRemoteCandidates();
      await this.pc.setLocalDescription(await this.pc.createAnswer());
      this.signaling.publish(`session:${this.sessionId}`, JSON.stringify({
        answer: this.pc.localDescription,
        sessionId: this.sessionId,
        trickle: true,
        ...(this.flowControl ? { flowControl: 1 } : {}),
        ...(this.flowControl && this.receiveBatchBytes === 256 * 1024 ? { receiveBatchBytes: this.receiveBatchBytes } : {}),
        ...(this.flowControl && this.lanes > 0 ? { lanes: this.lanes, laneProtocol: LANE_PROTOCOL } : {}),
        gen: env.gen,
      }));
    } catch (e) {
      this.remoteDescriptionSet = !!(this.pc && this.pc.currentRemoteDescription);
      console.debug("resume renegotiation failed", e);
      return;
    }
    if (this._bindWatchdog) this._bindWatchdog();
  }

  async _flushRemoteCandidates() {
    for (const c of this.remoteCandidates.splice(0)) await this._addCandidate(c);
  }

  async _addCandidate(c) {
    try { await this.pc.addIceCandidate(c); } catch (e) { console.debug("addIceCandidate ignored", e); }
  }

  async _receive({ dest, onInbound }) {
    const sessionId = this.sessionId;
    const fileMetas = this.fileMetas;
    const fromCode = this.fromCode;
    const totalExpected = fileMetas.reduce((a, f) => a + f.size, 0);
    const canNegotiateCredit = this.envelope?.flowControl === 1 && this.resumeCapable && fileMetas.length > 0 &&
      canSendTransferCredit({ remoteSdp: this.envelope.offer?.sdp ?? "", sessionId });
    const requestedReceiveBatchBytes = canNegotiateCredit && this.envelope.receiveBatchBytes === 256 * 1024
      ? 256 * 1024 : undefined;
    let dc = this.dc;
  let received = 0;
  let index = 0;
  let writer = null;       // OPFS WritableStream (fallback path)
  let swWriter = null;     // Service Worker download stream (preferred)
  let memBuffer = null;
  let opfsRoot = null;
  let opfsName = null;
  let opfsIndex = -1;
  let opfsSwept = false;
  let flushedBytes = 0;
  let swBytesWritten = 0;
  // Straight to Downloads, without a copy (direct_save.js). The stream lives
  // as long as this page, so a new connection goes on writing into it.
  const mayGoDirect = !this.snippetKind && canNegotiateCredit && supportsSwDownload() && canSaveDirectly();
  let goesDirect = mayGoDirect && savesDirectly(totalExpected);
  let acknowledgeStep = null; // of the batch that waits for the download
  let pauseTimer = null;
  const setPaused = (paused) => {
    clearInterval(pauseTimer);
    pauseTimer = null;
    if (receiverFailed || receiveDone || this.closed) return;
    slot.update({ status: paused ? DOWNLOAD_PAUSED : "Receiving" });
    if (!paused) return;
    acknowledgeStep?.();
    pauseTimer = setInterval(() => acknowledgeStep?.(), PAUSE_STEP_MS);
  };
  const openDirect = async (name, size) => {
    const opened = await startSwDownload(name, size, {
      patient: true,
      onPause: setPaused,
    });
    if (receiverFailed || this.closed) {
      await opened.abort();
      throw new Error("transfer aborted");
    }
    return opened;
  };
  const downloaded = new Set();
  // Serializes data-channel message handling. Messages arrive in order, but
  // openWriter/closeWriter/flushBatch can await; without serialization a data
  // chunk could race a NEXT/EOF close — writing into the closing file and
  // corrupting it.
  //
  // The pump stays synchronous while a chunk only enters the in-memory batch.
  // A Promise is created only for the first open, a full-batch flush, or a
  // control marker that really needs I/O. This avoids one Promise/closure per
  // data-channel frame on the browser main thread.
  const recvQueue = [];
  let recvQueueHead = 0;
  let recvDraining = false;
  let receiverFailed = false;
  let pausedChannel = null;
  let parkingPromise = null;
  let receiveCredit = null;
  let creditChannel = null;
  let fileReceived = 0;
  let preparedWriter = null;

  // Soft watermark on queued-but-unflushed receive bytes. The queue is still
  // bounded by a sustained safety guard: a transient writeback stall can
  // spike the queue, but storage that stays behind must fail before the tab
  // reaches an OOM-bound state.
  const BACKLOG_WARN_STEP = 64 * 1024 * 1024;
  const BACKLOG_HIGH_BYTES = 96 * 1024 * 1024;
  const BACKLOG_SUSTAIN_MS = 2500;
  let backlogBytes = 0;
  let backlogWarnAt = BACKLOG_WARN_STEP;
  let backlogTimer = null;

  // Coalesce incoming 64 KB chunks into ~1 MB writes. One awaited write per
  // chunk drowns the sink in per-write overhead; batching cuts the awaited
  // writes ~64×. OPFS takes a Blob over the staged chunks (no big JS buffer);
  // the SW stream wants a single contiguous Uint8Array, built only on flush.
  const WRITE_BATCH_BYTES = 1 << 20;
  const abortOutput = (output) => {
    if (!output) return;
    try { void Promise.resolve(output.abort()).catch(() => {}); } catch (_) {}
  };
  const joined = (pending, byteLength) => {
    const merged = new Uint8Array(byteLength);
    let off = 0;
    for (const c of pending) {
      merged.set(c, off);
      off += c.byteLength;
    }
    return merged;
  };
  // The browser's storage is full: what is in it goes to Downloads first,
  // then the rest, straight. [last] is the batch that did not fit.
  const moveToDownloads = async (last) => {
    const name = opfsName;
    const file = await (await opfsRoot.getFileHandle(name)).getFile();
    if (file.size < flushedBytes) throw new Error(RECEIVER_STORAGE_FULL);
    let output;
    try {
      output = await openDirect(await downloadName(fileMetas[index].name, file), fileMetas[index].size);
    } catch (e) {
      if (receiverFailed || this.closed) throw e;
      throw new Error(RECEIVER_STORAGE_FULL);
    }
    // Never neither of the two: the next message would open a third.
    swWriter = output;
    abortOutput(writer);
    writer = null;
    dest = { kind: "direct" };
    goesDirect = true;
    slot.update({ direct: true });
    try {
      const reader = file.slice(0, flushedBytes).stream().getReader();
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        await output.write(value);
      }
      await output.write(last);
    } catch (e) {
      if (receiverFailed || this.closed) throw e;
      throw new Error(DOWNLOAD_STOPPED);
    }
    opfsName = null;
    dropLater(opfsRoot, name, 0);
  };
  const writeReceivedBatch = async (pending, byteLength) => {
    const creditForWrite = receiveCredit;
    let acknowledged = 0;
    if (swWriter) {
      const output = swWriter;
      const merged = joined(pending, byteLength);
      pending.length = 0;
      const step = Math.floor(byteLength / PAUSE_STEPS);
      acknowledgeStep = () => {
        if (!creditForWrite || creditForWrite !== receiveCredit || step < 1 || acknowledged + step >= byteLength) return;
        acknowledged += step;
        creditForWrite.complete(step);
      };
      try {
        await output.write(merged);
        if (!receiverFailed && !this.closed) {
          swBytesWritten += byteLength;
          if (dest.kind === "direct") flushedBytes += byteLength;
        }
      } catch (e) {
        if (receiverFailed || this.closed) throw e;
        if (dest.kind === "direct") throw new Error(DOWNLOAD_STOPPED);
        const msg = e && e.message ? e.message : "";
        if (swBytesWritten === 0 && /stalled|stopped writing/i.test(msg)) {
          abortOutput(output);
          swWriter = null;
          await openOpfsWriter({ prepend: [merged] });
        } else {
          throw e;
        }
      } finally {
        acknowledgeStep = null;
      }
    } else if (writer) {
      const output = writer;
      // The writer takes the chunks away, also when it fails.
      const spare = mayGoDirect && dest.kind === "opfs-resume" ? joined(pending, byteLength) : null;
      try {
        await output.writeBatch(pending);
      } catch (e) {
        if (receiverFailed || this.closed || !spare || !isStorageFull(e)) throw e;
        await moveToDownloads(spare);
      }
      if (!receiverFailed && !this.closed) flushedBytes += byteLength;
    } else {
      throw new Error("receiver storage writer closed");
    }
    if (!receiverFailed && !this.closed && creditForWrite) creditForWrite.complete(byteLength - acknowledged);
  };
  const writePipeline = createReceiveWritePipeline({
    batchBytes: requestedReceiveBatchBytes ?? WRITE_BATCH_BYTES,
    writeBatch: writeReceivedBatch,
    onError: (error) => fail(error),
  });
  const flushBatch = () => writePipeline.flush();
  const pendingReceiveBytes = () => backlogBytes + writePipeline.bufferedBytes;

  const slot = onInbound({
    id: sessionId,
    from: fromCode,
    files: fileMetas,
    sent: 0,
    total: totalExpected,
    status: "Receiving",
  });

  // Repaint progress at most once per animation frame. The old code painted
  // on every chunk — 65k synchronous layout reflows per GB, which capped
  // throughput on the main thread. The byte counter stays exact; only the
  // DOM write is throttled.
  //
  // Background tabs freeze rAF, so a 250 ms timer is the fallback — without
  // it the bar looks "stopped" even while bytes are still arriving.
  let pendingPaint = null;
  let paintStopped = false;
  const cancelPaint = () => {
    const pending = pendingPaint;
    pendingPaint = null;
    if (!pending) return;
    if (pending.frame !== null) cancelAnimationFrame(pending.frame);
    if (pending.timer !== null) clearTimeout(pending.timer);
  };
  const stopPaint = () => {
    paintStopped = true;
    cancelPaint();
  };
  const schedulePaint = () => {
    if (pendingPaint || paintStopped || receiverFailed || this.closed) return;
    const pending = { frame: null, timer: null };
    pendingPaint = pending;
    const flushPaint = () => {
      if (pendingPaint !== pending) return;
      cancelPaint();
      if (paintStopped || receiverFailed || this.closed) return;
      slot.update({ sent: received });
    };
    pending.frame = requestAnimationFrame(flushPaint);
    pending.timer = setTimeout(flushPaint, 250);
  };

  // The copy a saved file was saved from.
  const dropSaved = (name, size) => dropLater(opfsRoot, name, dropDelayMs(size));

  const openOpfsWriter = async ({ resume = false, prepend = null } = {}) => {
    if (receiverFailed || this.closed) throw new Error("transfer aborted");
    opfsRoot = opfsRoot || await navigator.storage.getDirectory();
    if (!opfsSwept) {
      // Once per receive: what earlier transfers left behind.
      opfsSwept = true;
      const own = resumeStoreName(sessionId, 0).slice(0, -1);
      await sweepReceived(opfsRoot, { keep: (name) => name.startsWith(own) });
    }
    opfsIndex = index;
    opfsName = resume
      ? resumeStoreName(sessionId, index)
      : `filester-dl-${Date.now()}-${index}`;
    const fh = await opfsRoot.getFileHandle(opfsName, { create: true });
    const existing = resume ? (await (await fh.getFile()).size) : 0;
    const openedWriter = await createOpfsWriter(fh, {
      keepExistingData: resume && existing > 0,
      preferSyncAccess: fileMetas[index].size >= WRITE_BATCH_BYTES,
    });
    if (receiverFailed || this.closed) {
      await openedWriter.abort();
      throw new Error("transfer aborted");
    }
    writer = openedWriter;
    if (resume && existing > 0) {
      await writer.seek(existing);
      flushedBytes = existing;
    } else {
      flushedBytes = 0;
    }
    if (!prepend) fileReceived = flushedBytes;
    dest = { kind: resume ? "opfs-resume" : "opfs" };
    if (prepend && prepend.length) {
      const n = prepend.reduce((a, c) => a + c.byteLength, 0);
      await writer.writeBatch(prepend);
      flushedBytes += n;
    }
    slot.update({ status: "Receiving" });
  };

  const openWriter = async () => {
    const meta = fileMetas[index];
    if (this.snippetKind) {
      // At most SNIPPET_MAX_BYTES, and never a download: memory, no credit.
      dest = { kind: "memory" };
      memBuffer = [];
      slot.update({ status: "Receiving" });
      return;
    }
    // Without an extension the name has to wait for the first bytes (below).
    if (goesDirect && hasExtension(meta.name)) {
      try {
        swWriter = await openDirect(meta.name, meta.size);
        fileReceived = 0;
        flushedBytes = 0;
        dest = { kind: "direct" };
        slot.update({ status: "Receiving", direct: true });
        return;
      } catch (error) {
        if (receiverFailed || this.closed) throw error;
        goesDirect = false; // with a copy, as always
      }
    }
    // Resume-capable sessions keep OPFS as the source of truth so a
    // reconnect can append. An impatient download stream cannot.
    if (this.resumeCapable) {
      try {
        await openOpfsWriter({ resume: true });
        return;
      } catch (error) {
        if (receiverFailed || this.closed || this.flowControl) throw error;
        abortOutput(writer);
        writer = null;
        dest = { kind: "memory" };
        slot.update({ status: "Receiving (in memory)" });
        memBuffer = [];
        return;
      }
    }
    // 1. Preferred: stream straight to the browser's download manager via
    //    the Service Worker — one disk write, progressive, no path prompt.
    //    Its file name is fixed before any byte arrives, so a name without
    //    an extension (a photo shared from iOS Photos is "IMG_9212") would
    //    be saved as is, and Chrome makes it "IMG_9212.txt". Such a file
    //    goes to OPFS or memory instead, whose save adds the extension its
    //    first bytes call for (downloadName).
    if (supportsSwDownload() && hasExtension(meta.name)) {
      try {
        const openedWriter = await startSwDownload(meta.name, meta.size);
        if (receiverFailed || this.closed) {
          await openedWriter.abort();
          throw new Error("transfer aborted");
        }
        swWriter = openedWriter;
        fileReceived = 0;
        dest = { kind: "sw" };
        slot.update({ status: "Receiving" });
        return;
      } catch (error) {
        if (receiverFailed || this.closed) throw error;
        swWriter = null; // fall through to OPFS
      }
    }
    // 2. OPFS: stream to the Origin Private File System instead of buffering
    //    the whole file in RAM. closeWriter then hands the OPFS file to the
    //    browser as a download — that's a second disk write (a copy), but it
    //    keeps multi-GB transfers off the JS heap.
    try {
      await openOpfsWriter({ resume: false });
      return;
    } catch (error) {
      if (receiverFailed || this.closed || this.flowControl) throw error;
      abortOutput(writer);
      writer = null;
      // 3. Last resort: accumulate in RAM (OOMs on huge files, but only
      //    reachable on browsers lacking both the SW path and OPFS).
      dest = { kind: "memory" };
      slot.update({ status: "Receiving (in memory)" });
    }
    memBuffer = [];
  };

  const closeWriter = async () => {
    const meta = fileMetas[index];
    if (this.flowControl && meta?.size === 0 && !writer && !swWriter && !memBuffer) {
      await openWriter();
    }
    // Drain any staged chunks to disk before we close/hand off the file.
    await flushBatch();
    if (this.flowControl && meta && fileReceived !== meta.size) {
      throw new Error("received file size does not match its manifest");
    }
    if ((dest.kind === "sw" || dest.kind === "direct") && swWriter) {
      // The browser already started writing to Downloads as bytes arrived;
      // closing the stream just signals EOF so it finalizes the file.
      await swWriter.close();
      swWriter = null;
      downloaded.add(index);
      return;
    }
    if ((dest.kind === "opfs" || dest.kind === "opfs-resume") && writer) {
      const name = opfsName;
      await writer.close();
      writer = null;
      opfsName = null;
      downloaded.add(index);
      // Hand the OPFS-backed file to the browser as a download. The blob URL
      // streams from disk, so the bytes never re-enter the JS heap. The copy
      // goes later (dropSaved): right now the download still reads it.
      const fh = await opfsRoot.getFileHandle(name);
      const file = await fh.getFile();
      await saveReceived(file, meta.name, dropDelayMs(file.size));
      dropSaved(name, file.size);
      return;
    }
    if (memBuffer && this.snippetKind) {
      const bytes = new Uint8Array(await new Blob(memBuffer).arrayBuffer());
      memBuffer = null;
      downloaded.add(index);
      slot.showSnippet?.(this.snippetKind, bytes);
      return;
    }
    if (memBuffer) {
      const blob = new Blob(memBuffer, { type: "application/octet-stream" });
      memBuffer = null;
      await saveReceived(blob, meta.name, 1000);
    }
  };

  const stopBacklogGuard = () => {
    if (backlogTimer) {
      clearTimeout(backlogTimer);
      backlogTimer = null;
    }
  };

  const armBacklogGuard = () => {
    if (
      pendingReceiveBytes() < BACKLOG_HIGH_BYTES ||
      receiverFailed ||
      receiveDone ||
      this.closed
    ) {
      stopBacklogGuard();
      return;
    }
    if (backlogTimer) return;
    backlogTimer = setTimeout(() => {
      backlogTimer = null;
      if (
        pendingReceiveBytes() >= BACKLOG_HIGH_BYTES &&
        !receiverFailed &&
        !receiveDone &&
        !this.closed
      ) {
        fail(
          new Error(
            "receiver storage cannot keep up with the network — transfer aborted",
          ),
        );
      }
    }, BACKLOG_SUSTAIN_MS);
  };

  // Latched once EOF has been flushed to disk/download: after this point a remote teardown (the sender closes its
  // PeerConnection the instant it sees DONE) must not paint Failed over Done.
  let receiveDone = false;
  const fail = (e) => {
    if (receiveDone || receiverFailed) return;
    receiverFailed = true;
    this._abortReceive(e);
    console.error("filester receive failed:", e);
    if (isStorageFull(e)) {
      e = new Error(RECEIVER_STORAGE_FULL);
      // Before close(): it leaves the session channel.
      this.signaling.publish(`session:${this.sessionId}`, storageFullNotice(this.sessionId));
    }
    slot.update({ status: `Failed: ${e && e.message ? e.message : e}` });
    if (this.watchdog) this.watchdog.cancel();
    this.close();
  };
  // Exposed so a `resumeAbandoned` notice on the signalling channel can end a
  // parked receive without waiting out the backstop timer.
  this._failReceive = fail;
  this._abortReceive = (error = new Error("transfer aborted")) => {
    if (this._closeLanes) this._closeLanes();
    preparedWriter = null;
    writePipeline.abort(error);
    if (this._cancelResumeWait) this._cancelResumeWait();
    if (this._stopResumeProgress) this._stopResumeProgress();
    stopBacklogGuard();
    stopPaint();
    abortOutput(writer);
    writer = null;
    abortOutput(swWriter);
    swWriter = null;
    clearInterval(pauseTimer);
    // Part of a file nobody will finish: its session is over.
    if (opfsRoot && opfsName && !downloaded.has(opfsIndex)) dropLater(opfsRoot, opfsName, 2000);
    opfsName = null;
  };

  const parkWriters = async () => {
    preparedWriter = null;
    pausedChannel = dc;
    if (parkingPromise) return parkingPromise;
    if (this._stopResumeProgress) this._stopResumeProgress();
    parkingPromise = new Promise((resolve, reject) => {
      enqueueReceiverMessage(async () => {
        try {
          if (receiverFailed || this.closed) throw new Error("transfer aborted");
          await flushBatch();
          if (writer) {
            await writer.close();
            writer = null;
          }
          if (swWriter && dest.kind !== "direct") {
            abortOutput(swWriter);
            swWriter = null;
          }
          resolve();
        } catch (error) {
          reject(error);
          fail(error);
        }
      }, 0);
    }).finally(() => { parkingPromise = null; });
    return parkingPromise;
  };

  const sendResumeCursor = async ({ keepPreparedWriter = false } = {}) => {
    if (!this.resumeCapable && !this.flowControl) return;
    const ch = this.dc;
    const creditPc = this.pc;
    const preservePrepared = keepPreparedWriter && preparedWriter &&
      preparedWriter.writer === writer && preparedWriter.pc === creditPc && preparedWriter.channel === ch &&
      this.flowControl && !receiveCredit && !creditChannel && ch === dc && ch === pausedChannel &&
      ch?.readyState === "open" && !receiverFailed && !receiveDone && !this.closed &&
      !parkingPromise && !recvDraining && recvQueueHead === recvQueue.length &&
      writePipeline.bufferedBytes === 0 && backlogBytes === 0 && received === 0 &&
      index === 0 && fileMetas[0]?.size > 0 && flushedBytes === 0 && fileReceived === 0;
    preparedWriter = null;
    if (!preservePrepared) await parkWriters();
    if (receiverFailed || this.closed || ch !== this.dc || creditPc !== this.pc) return;
    if (this.snippetKind && memBuffer && !downloaded.has(index)) {
      // An in-memory snippet has nothing flushed, so the cursor below asks
      // for it from the start: drop what came before the reconnect.
      received -= fileReceived;
      fileReceived = 0;
      flushedBytes = 0;
      memBuffer = [];
    }
    while (index < fileMetas.length) {
      const expected = fileMetas[index].size;
      if (expected > 0 && flushedBytes >= expected) {
        if (swWriter && dest.kind === "direct") {
          await swWriter.close();
          swWriter = null;
          downloaded.add(index);
        }
        if (!downloaded.has(index) && opfsRoot) {
          try {
            const name = resumeStoreName(sessionId, index);
            const fh = await opfsRoot.getFileHandle(name);
            const file = await fh.getFile();
            await saveReceived(file, fileMetas[index].name, dropDelayMs(file.size));
            downloaded.add(index);
            dropSaved(name, file.size);
          } catch (_) {}
        }
        index += 1;
        flushedBytes = 0;
        if (index < fileMetas.length && opfsRoot) {
          try {
            const fh = await opfsRoot.getFileHandle(resumeStoreName(sessionId, index));
            flushedBytes = (await fh.getFile()).size;
          } catch (_) {
            flushedBytes = 0;
          }
        }
        continue;
      }
      break;
    }
    if (receiverFailed || this.closed || !ch || ch !== this.dc || creditPc !== this.pc || ch.readyState !== "open") return;
    if (this.flowControl && creditChannel !== ch) {
      const initialConsumed = fileMetas.slice(0, index).reduce((sum, meta) => sum + meta.size, 0) + flushedBytes;
      receiveCredit = createReceiveCredit({
        sessionId,
        epoch: crypto.randomUUID(),
        initialConsumed,
        totalBytes: totalExpected,
        send: (message) => {
          if (!receiverFailed && !this.closed && ch === this.dc &&
              ch !== pausedChannel && ch.readyState === "open") ch.send(message);
        },
      });
      creditChannel = ch;
      received = initialConsumed;
      fileReceived = flushedBytes;
    }
    if (pausedChannel === ch) pausedChannel = null;
    if (this.flowControl) receiveCredit.grant();
    const cursorIndex = Math.min(index, Math.max(0, fileMetas.length - 1));
    const cursorOffset = index < fileMetas.length ? flushedBytes : (fileMetas[cursorIndex]?.size ?? 0);
    try { ch.send(formatResumeMarker(cursorIndex, cursorOffset)); } catch (_) {}
    // A copy says so when it is opened again; a download just goes on.
    if (swWriter && dest.kind === "direct") slot.update({ status: "Receiving" });
  };

  // Bounds a parked receiver's wait for the sender's resume offer. The sender
  // can exhaust its retries and fail; without this the row would sit on
  // "Reconnecting…" forever with a partial file and no verdict.
  let resumeWaitTimer = null;
  const cancelResumeWait = () => {
    if (resumeWaitTimer) {
      clearTimeout(resumeWaitTimer);
      resumeWaitTimer = null;
    }
  };
  const armResumeWait = () => {
    cancelResumeWait();
    resumeWaitTimer = setTimeout(() => {
      resumeWaitTimer = null;
      if (receiveDone || receiverFailed || this.closed) return;
      if (this.dc && this.dc.readyState === "open") return;
      fail(new Error("the sender never reconnected — transfer incomplete"));
    }, RESUME_OFFER_WAIT_MS);
  };
  this._cancelResumeWait = cancelResumeWait;

  // Non-destructive progress report: unlike sendResumeCursor it never parks
  // the writer, it just reports what is already flushed, so the number is
  // always a safe resume point.
  let resumeProgressTimer = null;
  const stopResumeProgress = () => {
    if (resumeProgressTimer) {
      clearInterval(resumeProgressTimer);
      resumeProgressTimer = null;
    }
  };
  const startResumeProgress = () => {
    if (!this.resumeCapable || receiveDone || receiverFailed || this.closed) return;
    stopResumeProgress();
    resumeProgressTimer = setInterval(() => {
      if (receiveDone || receiverFailed || this.closed) return;
      const ch = this.dc;
      if (!ch || ch.readyState !== "open") return;
      try {
        ch.send(formatResumeMarker(index, flushedBytes));
      } catch (_) {
        // A dying channel surfaces through the watchdog; a dropped progress
        // frame is not itself a failure.
      }
    }, RESUME_PROGRESS_INTERVAL_MS);
  };
  this._stopResumeProgress = stopResumeProgress;

  const resumeAwareFail = (e) => {
    if (this.resumeCapable && !receiveDone && !receiverFailed && !this.closed) {
      slot.update({ status: "Reconnecting…" });
      void parkWriters().catch(fail);
      if (this.watchdog) {
        try { this.watchdog.cancel(); } catch (_) {}
      }
      armResumeWait();
      return;
    }
    fail(e);
  };

  // The answerer can't initiate an ICE restart, so when the direct window
  // lapses we wait across BOTH sender relay stages for a relay-flagged restart
  // offer. The offer's arrival re-arms the same two-stage budget via
  // this.watchdog in _onSignal; only a full sender relay cycle may fail.
  let relayWaited = false;
  const bindWatchdog = () => {
    if (this.watchdog) {
      try { this.watchdog.cancel(); } catch (_) {}
    }
    const next = wireIceWatchdog({
    pc: this.pc,
    dcRef: () => this.dc,
    fail: resumeAwareFail,
    // Answerer can't publish an ICE-restart offer. Ask the offerer to
    // re-gather — the other side's ICE often stays "connected" while the browser
    // sits in disconnected, so without this the sender never restarts
    // and we used to fail a live receive after the 12s grace.
    onEstablishedFailure: () => {
      this.signaling.publish(`session:${this.sessionId}`, JSON.stringify({
        restartRequest: true,
        sessionId: this.sessionId,
      }));
    },
    onDirectFailure: ({ allowEscalate = true } = {}) => {
      if (!relayWaited) {
        relayWaited = true;
        // The offerer may spend one full stage-1 window before publishing
        // stage 2. Keep the answerer alive for both stages.
        if (this.watchdog) this.watchdog.rearm(TURN_FALLBACK_MS * 2);
        return true;
      }
      // Already waiting on the sender's relay restart. Keep the armed
      // window when a stale path-'failed' arrives; only the window expiry
      // (allowEscalate) may fall through to fail.
      return !allowEscalate;
    },
  });
    this.watchdog = next;
    return next;
  };
  bindWatchdog();
  this._bindWatchdog = bindWatchdog;
  this._parkWriters = parkWriters;
  this._sendResumeCursor = sendResumeCursor;

  const releaseBacklog = (delta) => {
    if (!delta) return;
    backlogBytes = Math.max(0, backlogBytes - delta);
    if (pendingReceiveBytes() < BACKLOG_HIGH_BYTES) stopBacklogGuard();
  };

  const completeReceivedChunk = (byteLength) => {
    received += byteLength;
    fileReceived += byteLength;
    schedulePaint();
  };

  const finishEof = async () => {
    if (this.flowControl && index < fileMetas.length - 1) {
      throw new Error("EOF arrived before every manifest file");
    }
    // A text or link runs without credit: check its size here, before it is
    // shown, so a cut-short one never looks whole.
    if (this.snippetKind && fileReceived !== fileMetas[index]?.size) {
      throw new Error("received text does not match its manifest size");
    }
    await closeWriter();
    if (receiverFailed || this.closed) return;
    if (this.flowControl && (!receiveCredit || receiveCredit.consumed !== totalExpected)) {
      throw new Error("received transfer size does not match its manifest");
    }
    // Mark success BEFORE acking: the sender shuts its PC down as soon as
    // it sees DONE, which closes our channel. If the watchdog is still armed
    // across that window it mislabels a finished transfer as a drop.
    receiveDone = true;
    closeLanes();
    stopBacklogGuard();
    stopResumeProgress();
    stopPaint();
    slot.update({ sent: received, status: "Done" });
    if (this.watchdog) this.watchdog.cancel();
    try {
      dc.send(DONE_MARKER);
      // Drain DONE out of the send buffer before tearing down. pc.close()
      // discards anything still queued, so an immediate close can make the
      // sender fail even though every file byte arrived.
      const deadline = Date.now() + DONE_TIMEOUT_MS;
      while (dc.bufferedAmount > 0 && Date.now() < deadline) {
        await new Promise((r) => setTimeout(r, 50));
      }
      // An empty buffer only means DONE went out, not that it arrived. If its
      // packet is lost, closing now takes the resend with it and the sender
      // reports a failure for a file that is here. The sender closes as soon
      // as it has DONE: wait for that, for a moment.
      await peerClosed(dc, CONFIRM_LINGER_MS);
    } catch (_) {}
    try { dc.close(); } catch (_) {}
    this.close();
  };

  const advanceFile = async () => {
    // A text or link is one entry: there is no next file.
    if (this.snippetKind) throw new Error("unexpected next file marker");
    await closeWriter();
    if (receiverFailed || receiveDone || this.closed) return;
    index++;
    if (this.flowControl && index >= fileMetas.length) throw new Error("unexpected next file marker");
    await openWriter();
  };

  const processReceiverMessage = (d) => {
    if (typeof d === "string") {
      if (d === EOF_MARKER) return finishEof();
      if (d.startsWith(HASH_MARKER_PREFIX)) {
        // Legacy integrity trailer: hashing is gone, so consume old trailers
        // without comparing a digest that this receiver no longer computes.
        return null;
      }
      if (d === NEXT_FILE_MARKER) return advanceFile();
      if (typeof d === "string" && d.startsWith(RESUME_MARKER_PREFIX)) return null;
      return null;
    }

    // The first binary message opens the selected destination. That is
    // inherently asynchronous; subsequent chunks usually take the sync path.
    if (!writer && !swWriter && !memBuffer) {
      return openWriter().then(() => processReceiverMessage(d));
    }

    const bytes = d instanceof ArrayBuffer ? new Uint8Array(d) : d;
    // A text or link is held in memory without credit, so its manifest size
    // (at most SNIPPET_MAX_BYTES) is the only bound on what is kept.
    if ((this.flowControl || this.snippetKind) && bytes.byteLength > fileMetas[index].size - fileReceived) {
      throw new Error("received file exceeds its manifest size");
    }
    if (memBuffer) {
      memBuffer.push(bytes);
      completeReceivedChunk(bytes.byteLength);
      return null;
    }

    // Count the chunk as soon as it is staged. Waiting until flushBatch
    // resolves made the bar freeze for the whole disk/download write —
    // the sender still looks fine because SCTP is draining into JS.
    const byteLength = bytes.byteLength;
    const work = writePipeline.append(bytes);
    completeReceivedChunk(byteLength);
    return work;
  };

  // Processes one message and returns a Promise only when the message needs
  // an async open/flush/control operation. Synchronous paths release their
  // backlog immediately and create no Promise.
  const processOneReceiverMessage = (d, backlogDelta) => {
    if (typeof d === "function") return d();
    if (receiverFailed || receiveDone || this.closed) {
      releaseBacklog(backlogDelta);
      return null;
    }
    let work;
    try {
      work = processReceiverMessage(d);
    } catch (e) {
      releaseBacklog(backlogDelta);
      fail(e);
      return null;
    }
    if (!work) {
      releaseBacklog(backlogDelta);
      return null;
    }
    return work.then(
      () => releaseBacklog(backlogDelta),
      (e) => {
        releaseBacklog(backlogDelta);
        fail(e);
      },
    );
  };

  const drainReceiverMessages = () => {
    while (recvQueueHead < recvQueue.length) {
      const item = recvQueue[recvQueueHead];
      recvQueue[recvQueueHead++] = null;
      if (recvQueueHead >= 1024 && recvQueueHead * 2 >= recvQueue.length) {
        recvQueue.splice(0, recvQueueHead);
        recvQueueHead = 0;
      }
      const work = processOneReceiverMessage(item.data, item.backlogDelta);
      if (work) {
        // Continue only after the real I/O has completed. The rejection path
        // is handled by processOneReceiverMessage, so this is not an
        // unhandled rejection.
        void work.then(drainReceiverMessages, drainReceiverMessages);
        return;
      }
    }
    recvQueue.length = 0;
    recvQueueHead = 0;
    recvDraining = false;
  };

  const enqueueReceiverMessage = (d, backlogDelta) => {
    if (recvDraining) {
      recvQueue.push({ data: d, backlogDelta });
      return;
    }
    recvDraining = true;
    const work = processOneReceiverMessage(d, backlogDelta);
    if (work) {
      void work.then(drainReceiverMessages, drainReceiverMessages);
    } else if (recvQueue.length) {
      drainReceiverMessages();
    } else {
      recvDraining = false;
    }
  };

  // One message of the transfer's ordered stream, whether it was read off
  // the primary channel or put back in order from the lanes.
  const admitMessage = (ch, d) => {
    if (ch !== this.dc || receiverFailed || receiveDone || this.closed) return;
    // Count the chunk before it enters the pump and release it once the
    // message has been staged or flushed — the delta is exactly what sits
    // queued ahead of the sink.
    const backlogDelta = typeof d === "string" ? 0 : d.byteLength;
    if (this.flowControl && typeof d !== "string") {
      try {
        if (!receiveCredit || creditChannel !== ch) throw new Error("payload arrived before receiver credit");
        receiveCredit.accept(backlogDelta);
      } catch (error) { fail(error); return; }
    }
    if (backlogDelta) {
      backlogBytes += backlogDelta;
      if (pendingReceiveBytes() >= backlogWarnAt) {
        console.warn(
          `filester: receive backlog ${fmtBytes(pendingReceiveBytes())} — the sink ` +
          "is falling behind the network (slow disk?)",
        );
        backlogWarnAt += BACKLOG_WARN_STEP;
      }
      armBacklogGuard();
    }
    enqueueReceiverMessage(d, backlogDelta);
  };

  // Parallel lanes (lanes.js): the sender may spread a large file's payload
  // over extra connections. The gate reads the primary channel, puts framed
  // payload from every lane back in stream order and hands it to
  // admitMessage, so nothing downstream knows lanes exist. Lanes belong to
  // one primary channel: a resumed or restarted channel starts without them.
  let laneGate = null;
  let receiveLanes = null;
  let laneGeneration = 0;
  const closeLanes = () => {
    laneGeneration++;
    receiveLanes?.close();
    receiveLanes = null;
    laneGate = null;
  };
  this._closeLanes = closeLanes;
  const openLaneGate = (ch) => {
    const generation = laneGeneration;
    const gate = createLaneReceiver({
      deliver: (payload) => admitMessage(ch, payload),
      forward: (message) => admitMessage(ch, message),
      signal: (control) => {
        if (!receiveLanes) {
          receiveLanes = createReceiveLanes({
            limit: this.lanes,
            configuration: this.pc.getConfiguration(),
            sendControl: (message) => {
              if (ch.readyState === "open") ch.send(encodeLaneControl(message));
            },
            onFrame: (data) => {
              if (generation !== laneGeneration || ch !== this.dc || ch === pausedChannel ||
                  receiverFailed || receiveDone || this.closed) return;
              if (this.watchdog) this.watchdog.noteProgress();
              try { gate.acceptLane(data); } catch (error) { fail(error); }
            },
          });
        }
        receiveLanes.handleControl(control);
      },
    });
    return gate;
  };

  const wireDataChannel = (ch) => {
    if (preparedWriter && !preparedWriter.channel) preparedWriter.channel = ch;
    if (ch !== creditChannel) receiveCredit = null;
    dc = ch;
    this.dc = ch;
    closeLanes();
    laneGate = this.lanes > 0 ? openLaneGate(ch) : null;
    if (this.watchdog) this.watchdog.watchDc(ch);
    dc.binaryType = "arraybuffer";
    let opened = false;
    const onOpen = () => {
      if (opened || ch !== this.dc || ch.readyState !== "open" || receiverFailed || receiveDone || this.closed) return;
      if (this.flowControl && creditChannel === ch) return;
      opened = true;
      cancelResumeWait();
      if (this.resumeCapable || this.flowControl) pausedChannel = ch;
      void sendResumeCursor({ keepPreparedWriter: true }).then(startResumeProgress).catch(fail);
    };
    if (dc.readyState === "open") onOpen();
    else dc.addEventListener("open", onOpen);
    dc.onmessage = (e) => {
      if (ch !== this.dc || ch === pausedChannel || receiverFailed || receiveDone || this.closed) return;
      // Proof of life for the ICE grace timer: as long as chunks arrive,
      // a disconnected ICE path is not a dropped transfer.
      if (this.watchdog) this.watchdog.noteProgress();
      if (!laneGate) { admitMessage(ch, e.data); return; }
      try { laneGate.acceptPrimary(e.data); } catch (error) { fail(error); }
    };
  };

  this._rewireDataChannel = wireDataChannel;
  if (canNegotiateCredit) {
    const preparation = { writer: null, pc: this.pc, channel: this.dc };
    preparedWriter = preparation;
    // A download shows up in the browser's list at once: that waits for the
    // first byte.
    const later = goesDirect && hasExtension(fileMetas[0].name);
    if (!later) await openWriter();
    if (receiverFailed || this.closed) return;
    this.creditEligible = later || (!memBuffer && Boolean(writer));
    this.flowControl = this.creditEligible;
    this.receiveBatchBytes = this.creditEligible ? requestedReceiveBatchBytes : undefined;
    // Parallel lanes need the credit protocol: its consumed count is what
    // tells the sender how far the in-order stream has got.
    this.lanes = this.creditEligible && !lanesDisabledLocally() ? grantedLaneCount(this.envelope) : 0;
    if (writer && this.creditEligible && preparedWriter === preparation && this.pc === preparation.pc) preparation.writer = writer;
    else preparedWriter = null;
  }
  dc = this.dc;
  const channelPc = this.pc;
  if (dc) wireDataChannel(dc);
  else this.pc.ondatachannel = (ev) => {
    if (this.closed || this.pc !== channelPc) return;
    wireDataChannel(ev.channel);
  };

  }
}

/**
 * Accepts `envelope`. `onInbound(initial)` returns the row that shows it:
 * { update(patch), showSnippet(kind, bytes) }.
 */
export async function acceptOffer({ signaling, envelope, onInbound, fromCode }) {
  const prepared = new PreparedReceiver({ signaling, envelope, fromCode });
  prepared.snippetKind = snippetOfferKind(envelope.files);
  // Replaced as soon as the first file opens (openWriter).
  return prepared.accept({ dest: { kind: "memory" }, onInbound });
}
