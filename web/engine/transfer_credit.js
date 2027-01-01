// SPDX-License-Identifier: AGPL-3.0-only

export const CREDIT_MARKER_PREFIX = "__FILESTER_CREDIT__";
export const CREDIT_WINDOW_BYTES = 8 * 1024 * 1024;

const validOffset = (value) => Number.isSafeInteger(value) && value >= 0;
const validIdentity = (value) => typeof value === "string" && value.length > 0;

export function canSendTransferCredit({ remoteSdp, sessionId } = {}) {
  if (typeof remoteSdp !== "string" || !validIdentity(sessionId)) return false;
  let remoteLimit = null;
  for (const line of remoteSdp.split(/[\r\n]+/)) {
    const normalized = line.trim();
    if (!/^a\s*=\s*max-message-size/i.test(normalized)) continue;
    const match = /^a=max-message-size:([0-9]+)$/.exec(normalized);
    if (!match) return false;
    const limit = Number(match[1]);
    if (!Number.isSafeInteger(limit)) return false;
    if (remoteLimit === null || remoteLimit === 0) remoteLimit = limit;
    else if (limit > 0 && limit < remoteLimit) remoteLimit = limit;
  }
  const maximum = remoteLimit ?? 65536;
  if (maximum === 0) return true;
  const largestFrame = CREDIT_MARKER_PREFIX + JSON.stringify({
    v: 1,
    sessionId,
    epoch: "0".repeat(64),
    consumed: Number.MAX_SAFE_INTEGER,
    window: CREDIT_WINDOW_BYTES,
  });
  return new TextEncoder().encode(largestFrame).byteLength <= maximum;
}

export function parseCreditMarker(message, { sessionId, epoch } = {}) {
  if (typeof message !== "string" || !message.startsWith(CREDIT_MARKER_PREFIX)) return null;
  let credit;
  try { credit = JSON.parse(message.slice(CREDIT_MARKER_PREFIX.length)); } catch (_) {
    throw new Error("invalid receiver credit");
  }
  if (credit && ((typeof credit.sessionId === "string" && sessionId !== undefined &&
      credit.sessionId !== sessionId) || (typeof credit.epoch === "string" &&
      epoch != null && credit.epoch !== epoch))) return null;
  if (!credit || credit.v !== 1 || !validIdentity(credit.sessionId) ||
      !validIdentity(credit.epoch) || !validOffset(credit.consumed) ||
      !Number.isSafeInteger(credit.window) || credit.window <= 0 ||
      credit.window > CREDIT_WINDOW_BYTES) {
    throw new Error("invalid receiver credit");
  }
  return credit;
}

// Adaptive outstanding limit for wide-area routes (relayed, or a round trip
// too long for the fixed low-latency limit).
//
// Left at the 8 MiB wire window, a Chromium sender hands SCTP megabytes at
// once. SCTP's slow start then doubles its rate every round trip until it
// outruns what the sender's own network process can put on the wire, the
// overflow is discarded locally, and the association spends seconds in
// retransmission back-off. Over a 75 ms relayed round trip, three 192 MiB
// transfers ran at 1.4, 1.6 and 2.0 MiB/s, with 763 to 1304 packets
// discarded on send and stalls of 10 to 13 seconds.
//
// The limit starts small and grows one step per round while each step still
// buys throughput. Two rounds without growth mean the path is full: the limit
// steps back once and stays there. On that path the same three transfers,
// interleaved with the ones above, ran at 9.7, 14.9 and 15.4 MiB/s.
//
// The step is a fixed 256 KiB on purpose. While SCTP is still ramping up,
// every round is faster than the one before whatever the limit is, so the
// growth test keeps passing; the small step is what keeps the limit from
// running ahead of the path in that time. A step of a quarter of the limit,
// with longer rounds and a periodic re-probe after settling, was tried
// through the same relay: in both runs the limit reached the full 8 MiB
// window within a few seconds and never settled, which is no limit at all.
//
// Sending 32 KiB frames at least 0.6 ms apart instead of whole 256 KiB
// frames was tried too, to keep each burst inside what the renderer may have
// in flight to its network process. With browsers launched seconds before
// the transfer it looked like a gain (medians of 11.5 and 14.2 MiB/s over
// eleven 96 MiB runs each), but a browser that has just started discards far
// more than one that has been running. With the browsers given 25 seconds
// first, three 192 MiB runs each: 12.3, 12.6, 12.8 MiB/s for whole frames;
// 4.8, 12.2, 13.0 for spaced ones. No gain, so frames stay whole.
//
// For anyone measuring this again: a Chromium launched for the test stalls
// for a few hundred milliseconds about 13 seconds after it starts, which is
// enough for SCTP to time out twice and crawl for the rest of the transfer.
// Let the browsers sit for 25 seconds before connecting.
export const ADAPTIVE_LIMIT_STEP_BYTES = 256 * 1024;
const ADAPTIVE_MINIMUM_ROUND_MS = 150;
const ADAPTIVE_GROWTH_RATIO = 1.08;
const ADAPTIVE_STALLED_ROUNDS = 2;
// A wide-area credit can take a full round trip plus a receiver write to
// come back, so the 250 ms low-latency stall timeout would abandon the limit
// before the first acknowledgement arrives.
const ADAPTIVE_STALL_TIMEOUT_MS = 1000;

export function createSendCredit({ sessionId, initialConsumed = 0, totalBytes = Number.MAX_SAFE_INTEGER, timeoutMs = 60_000,
  softLimitTimeoutMs = 250, softLimitGraceMs = 250, setSoftLimitTimer = setTimeout, clearSoftLimitTimer = clearTimeout,
  now = () => performance.now() }) {
  if (!validIdentity(sessionId) || !validOffset(initialConsumed) || !validOffset(totalBytes) ||
      initialConsumed > totalBytes ||
      !Number.isFinite(timeoutMs) || timeoutMs <= 0 || !Number.isFinite(softLimitTimeoutMs) || softLimitTimeoutMs <= 0 ||
      !Number.isFinite(softLimitGraceMs) || softLimitGraceMs < 0 ||
      typeof setSoftLimitTimer !== "function" || typeof clearSoftLimitTimer !== "function" || typeof now !== "function") {
    throw new RangeError("invalid sender credit configuration");
  }
  let epoch = null;
  let windowBytes = 0;
  let consumed = initialConsumed;
  let submitted = initialConsumed;
  let failure = null;
  let timer = null;
  let maximumOutstandingBytes = CREDIT_WINDOW_BYTES;
  let softLimitConsumedAtInstall = initialConsumed;
  let softLimitTimer = null;
  let softTimerGeneration = 0;
  let softLimitExpired = false;
  let softLimitDisabled = false;
  let activeSoftLimitTimeoutMs = softLimitTimeoutMs;
  let adaptive = null;
  const waiters = new Set();
  const available = () =>
    epoch === null ? 0 : Math.min(windowBytes, maximumOutstandingBytes) - (submitted - consumed);
  const clearSoftTimer = () => {
    softTimerGeneration++;
    if (softLimitTimer !== null) clearSoftLimitTimer(softLimitTimer);
    softLimitTimer = null;
  };
  const close = (error = new Error("transfer aborted")) => {
    if (failure) return;
    failure = error;
    clearTimeout(timer);
    timer = null;
    clearSoftTimer();
    for (const waiter of waiters) waiter.reject(error);
    waiters.clear();
  };
  const armTimer = () => {
    clearTimeout(timer);
    timer = waiters.size ? setTimeout(() => {
      close(new Error("transfer stalled — receiver credit stopped advancing"));
    }, timeoutMs) : null;
  };
  const releaseWaiters = () => {
    for (const waiter of waiters) {
      if (waiter.bytes <= available()) {
        waiters.delete(waiter);
        waiter.resolve();
      } else if (epoch !== null && waiter.bytes > windowBytes) {
        waiters.delete(waiter);
        waiter.reject(new RangeError("payload exceeds receiver credit window"));
      }
    }
    if (!waiters.size) { clearTimeout(timer); timer = null; }
  };
  // Runs on every acknowledgement that advances consumption. A round is one
  // full limit's worth of acknowledged payload, so each measurement covers
  // the bytes the current limit actually admitted.
  const advanceAdaptiveLimit = () => {
    const state = adaptive;
    if (!state || state.settled || consumed - state.roundStartConsumed < maximumOutstandingBytes) return;
    const time = now();
    if (state.roundStartTime === null) {
      state.roundStartConsumed = consumed;
      state.roundStartTime = time;
      return;
    }
    const elapsed = time - state.roundStartTime;
    if (!(elapsed >= ADAPTIVE_MINIMUM_ROUND_MS)) return;
    const rate = (consumed - state.roundStartConsumed) / elapsed;
    state.roundStartConsumed = consumed;
    state.roundStartTime = time;
    if (rate > state.bestRate * ADAPTIVE_GROWTH_RATIO) {
      state.bestRate = rate;
      state.stalledRounds = 0;
      maximumOutstandingBytes = Math.min(windowBytes, maximumOutstandingBytes + ADAPTIVE_LIMIT_STEP_BYTES);
    } else if (++state.stalledRounds >= ADAPTIVE_STALLED_ROUNDS) {
      state.settled = true;
      maximumOutstandingBytes = Math.max(state.startBytes, maximumOutstandingBytes - ADAPTIVE_LIMIT_STEP_BYTES);
    }
  };
  const disableSoftLimit = () => {
    if (failure) return;
    softLimitDisabled = true;
    adaptive = null;
    maximumOutstandingBytes = CREDIT_WINDOW_BYTES;
    clearSoftTimer();
    releaseWaiters();
  };
  const expireSoftLimit = (generation) => {
    if (generation !== softTimerGeneration || failure) return;
    softLimitTimer = null;
    softLimitExpired = true;
    disableSoftLimit();
  };
  const updateSoftTimer = (progress = false) => {
    if (epoch === null || maximumOutstandingBytes >= windowBytes || !waiters.size) { clearSoftTimer(); return; }
    const wireAvailable = windowBytes - (submitted - consumed);
    let blocked = false;
    for (const waiter of waiters) {
      if (waiter.bytes > available() && waiter.bytes <= wireAvailable) { blocked = true; break; }
    }
    if (!blocked) { clearSoftTimer(); return; }
    if (softLimitTimer !== null && !progress) return;
    clearSoftTimer();
    const generation = softTimerGeneration;
    softLimitTimer = setSoftLimitTimer(() => {
      if (generation !== softTimerGeneration || failure) return;
      softLimitTimer = null;
      if (softLimitGraceMs > 0 && consumed > softLimitConsumedAtInstall) {
        clearSoftTimer();
        const graceGeneration = softTimerGeneration;
        softLimitTimer = setSoftLimitTimer(() => expireSoftLimit(graceGeneration), softLimitGraceMs);
      } else {
        expireSoftLimit(generation);
      }
    }, activeSoftLimitTimeoutMs);
  };
  const validateBytes = (bytes) => {
    if (failure) throw failure;
    if (!Number.isSafeInteger(bytes) || bytes <= 0 || bytes > CREDIT_WINDOW_BYTES ||
        (epoch !== null && bytes > windowBytes)) {
      throw new RangeError("payload exceeds receiver credit window");
    }
  };
  return {
    accept(message) {
      if (failure) throw failure;
      const credit = parseCreditMarker(message, { sessionId, epoch });
      if (!credit || credit.sessionId !== sessionId ||
          (epoch !== null && credit.epoch !== epoch)) return false;
      if ((epoch === null && credit.consumed !== initialConsumed) ||
          (epoch !== null && credit.window !== windowBytes) || credit.consumed > submitted) {
        const error = new Error("invalid receiver credit acknowledgement");
        close(error);
        throw error;
      }
      if (epoch !== null && credit.consumed <= consumed) return false;
      epoch = credit.epoch;
      windowBytes = credit.window;
      const progress = credit.consumed > consumed;
      consumed = credit.consumed;
      if (progress) advanceAdaptiveLimit();
      releaseWaiters();
      armTimer();
      updateSoftTimer(progress);
      return true;
    },
    setMaximumOutstandingBytes(limit) {
      if (failure) throw failure;
      if (!Number.isSafeInteger(limit) || limit <= 0 || limit > CREDIT_WINDOW_BYTES) {
        throw new RangeError("invalid outstanding payload limit");
      }
      if (softLimitDisabled) return false;
      adaptive = null;
      activeSoftLimitTimeoutMs = softLimitTimeoutMs;
      maximumOutstandingBytes = limit;
      softLimitConsumedAtInstall = consumed;
      releaseWaiters();
      updateSoftTimer();
      return true;
    },
    // Installs the adaptive limit described above, starting at startBytes.
    // Returns false once the soft limit has been disabled for this transfer.
    setAdaptiveOutstandingBytes(startBytes) {
      if (failure) throw failure;
      if (!Number.isSafeInteger(startBytes) || startBytes <= 0 || startBytes > CREDIT_WINDOW_BYTES) {
        throw new RangeError("invalid outstanding payload limit");
      }
      if (softLimitDisabled) return false;
      adaptive = { startBytes, roundStartConsumed: consumed, roundStartTime: null, bestRate: 0, stalledRounds: 0, settled: false };
      activeSoftLimitTimeoutMs = Math.max(softLimitTimeoutMs, ADAPTIVE_STALL_TIMEOUT_MS);
      maximumOutstandingBytes = startBytes;
      softLimitConsumedAtInstall = consumed;
      releaseWaiters();
      updateSoftTimer();
      return true;
    },
    tryReserve(bytes) {
      validateBytes(bytes);
      if (bytes > totalBytes - submitted) throw new RangeError("payload exceeds transfer size");
      if (bytes > available()) return false;
      if (!Number.isSafeInteger(submitted + bytes)) throw new RangeError("transfer byte count overflow");
      submitted += bytes;
      return true;
    },
    waitForCredit(bytes) {
      try { validateBytes(bytes); } catch (error) { return Promise.reject(error); }
      if (bytes <= available()) return Promise.resolve();
      const waiting = new Promise((resolve, reject) => waiters.add({ bytes, resolve, reject }));
      if (timer === null) armTimer();
      updateSoftTimer();
      return waiting;
    },
    close,
    disableSoftLimit,
    get submitted() { return submitted; },
    get consumed() { return consumed; },
    get available() { return available(); },
    get epoch() { return epoch; },
    get maximumOutstandingBytes() { return maximumOutstandingBytes; },
    get softLimitExpired() { return softLimitExpired; },
    get adaptiveLimitActive() { return adaptive !== null; },
    get adaptiveLimitSettled() { return adaptive !== null && adaptive.settled; },
  };
}

export function createReceiveCredit({ sessionId, epoch, initialConsumed = 0, totalBytes, send, windowBytes = CREDIT_WINDOW_BYTES }) {
  if (!validIdentity(sessionId) || !validIdentity(epoch) || !validOffset(initialConsumed) ||
      !validOffset(totalBytes) || initialConsumed > totalBytes || typeof send !== "function" ||
      !Number.isSafeInteger(windowBytes) || windowBytes <= 0 || windowBytes > CREDIT_WINDOW_BYTES) {
    throw new RangeError("invalid receiver credit configuration");
  }
  let consumed = initialConsumed;
  let accepted = initialConsumed;
  const grant = () => send(`${CREDIT_MARKER_PREFIX}${JSON.stringify({
    v: 1, sessionId, epoch, consumed, window: windowBytes,
  })}`);
  return {
    grant,
    accept(bytes) {
      if (!Number.isSafeInteger(bytes) || bytes < 0 || bytes > totalBytes - accepted ||
          bytes > windowBytes - (accepted - consumed)) {
        throw new Error("receiver credit window or transfer size exceeded");
      }
      accepted += bytes;
    },
    complete(bytes) {
      if (!Number.isSafeInteger(bytes) || bytes <= 0 || bytes > accepted - consumed) {
        throw new Error("invalid receiver consumption count");
      }
      consumed += bytes;
      grant();
    },
    get consumed() { return consumed; },
    get accepted() { return accepted; },
    get outstanding() { return accepted - consumed; },
  };
}
