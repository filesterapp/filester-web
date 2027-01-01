// SPDX-License-Identifier: AGPL-3.0-only

// Parallel lanes: extra peer connections that carry part of one transfer.
//
// Why: one SCTP association halves its congestion window on every lost packet
// and regains about one packet per round trip. On a real internet path (40 ms
// round trip, 0.02 % loss) that pins a single data channel connection near
// 1.4 MiB/s whatever the line can carry. Each association has its own window,
// so N connections carry about N times as much: measured on an emulated path
// with that delay and loss, 1 connection 1.4 MiB/s, 4 → 7.5, 8 → 14.9.
// More channels on the SAME connection share one window and gain nothing.
//
// Shape: the transfer stays one ordered byte stream. Inside a "framed
// section" every payload frame carries its absolute stream offset in an
// 8-byte header and may travel on any lane; the receiver puts frames back in
// order and hands them to the same pipeline that reads the primary channel.
// Sinks, credit, resume cursors and markers keep their single-stream meaning.
//
// Lanes are negotiated in the offer/answer envelopes (`lanes: n` with
// `laneProtocol: 2`) and set up over the primary data channel itself (LANE
// control frames below), so they inherit its authentication and need nothing
// from the signaling server.
//
// This is protocol 2. The sender rules that keep a transfer whole:
//   1. A frame of a section goes on an extra lane only once the receiver has
//      consumed past the section's start. That proves it has read `begin`,
//      and so everything before it on the primary channel. Otherwise a
//      later file's first frames could overtake its `begin` (and be thrown
//      out as outside the reorder window), or be read into the previous
//      file before that file's `end` arrived.
//   2. A frame never goes on the primary channel after its section's `end`.
//      The receiver holds the primary's messages after `end` and replays them
//      as plain messages, so a framed copy there was written as file data.
// A receiver only grants lanes to a sender that sends `laneProtocol: 2`, so a
// sender still running the first version gets one connection.

export const LANE_MARKER_PREFIX = "__FILESTER_LANE__";
export const LANE_PROTOCOL = 2;
export const LANE_HEADER_BYTES = 8;
// Extra connections beyond the primary one a peer will open or accept.
export const LANE_MAX_EXTRA = 7;
// Below this much remaining payload the setup round trips cost more than the
// extra lanes return.
export const LANE_MIN_BYTES = 32 * 1024 * 1024;
// Per-lane local send buffer. Small on purpose: a frame queued behind a
// stalled lane is a frame every other lane has to wait for.
export const LANE_BUFFERED_HIGH = 1024 * 1024;
export const LANE_BUFFERED_LOW = 256 * 1024;
// Bytes one lane may carry that the receiver has not consumed yet.
export const LANE_OUTSTANDING_BYTES = 1024 * 1024;
// How long the oldest unconsumed frame may sit before it is sent again on
// another lane. A lane that takes a retransmission timeout stalls for about
// a second; the others would otherwise fill the credit window and stop.
// The wait is LANE_HEDGE_FRAME_TIMES the time one frame is expected to take
// at the rate the receiver is consuming, between these two bounds: on a
// 190 ms route with loss a lane needs about a second per frame, and a fixed
// 400 ms sent 185 duplicates in a 64 MiB transfer.
export const LANE_HEDGE_MS = 400;
export const LANE_HEDGE_MAX_MS = 5_000;
export const LANE_HEDGE_FRAME_TIMES = 4;
const LANE_RATE_WINDOW_MS = 1_000;
export const LANE_OPEN_TIMEOUT_MS = 20_000;
// A lane's offer waits this long for its candidates so that it is one
// frame: set-up frames share the primary channel with the payload and each
// one waits behind whatever is already queued there.
export const LANE_OFFER_GATHER_MS = 300;
export const LANE_RETRY_DELAY_MS = 2_000;
// Frames further ahead of the in-order point than this are a protocol error.
// The sender may have at most the 8 MiB credit window outstanding, so an
// honest peer never holds more than that here; twice that leaves room for
// duplicates of hedged frames.
export const LANE_REORDER_LIMIT_BYTES = 16 * 1024 * 1024;

const CONTROL_TYPES = ["begin", "end", "offer", "answer", "ice", "close"];

// A per-browser off switch for support and for ruling lanes out while
// chasing a transfer problem: localStorage "filester.lanes" = "off".
export function lanesDisabledLocally(storage = globalThis.localStorage) {
  try { return storage?.getItem("filester.lanes") === "off"; } catch (_) { return false; }
}

export function negotiatedLaneCount(requested, { limit = LANE_MAX_EXTRA } = {}) {
  return Number.isSafeInteger(requested) && requested >= 1 ? Math.min(requested, limit) : 0;
}

// What a receiver grants for an offer: lanes only for a sender that speaks
// protocol 2.
export function grantedLaneCount(envelope) {
  return Number.isSafeInteger(envelope?.laneProtocol) && envelope.laneProtocol >= LANE_PROTOCOL
    ? negotiatedLaneCount(envelope.lanes) : 0;
}

// Extra lanes worth opening for `remainingBytes`: one per LANE_MIN_BYTES/2 of
// payload beyond the first, so a 32 MiB send opens one and 128 MiB opens all.
export function laneCountFor(remainingBytes, negotiated) {
  if (!Number.isSafeInteger(remainingBytes) || remainingBytes < LANE_MIN_BYTES) return 0;
  const bySize = Math.floor(remainingBytes / (LANE_MIN_BYTES / 2)) - 1;
  return Math.max(0, Math.min(negotiatedLaneCount(negotiated), bySize));
}

// The selected candidate pair with its two candidates, or null when the
// statistics are missing, ambiguous or carry no round-trip time. Kept in this
// file on purpose: browsers and the CDN cache each module for hours, and a
// fresh sender.js must link against whatever copy of the older modules is
// still cached.
function selectedLaneRoute(reports) {
  const entries = Array.isArray(reports) ? reports : reports && typeof reports.values === "function" ? [...reports.values()] : null;
  if (!entries) return null;
  const byId = new Map();
  const selected = new Set();
  for (const report of entries) {
    if (!report || typeof report.id !== "string" || !report.id) return null;
    byId.set(report.id, report);
    if (report.type === "transport" && typeof report.selectedCandidatePairId === "string" && report.selectedCandidatePairId) {
      selected.add(report.selectedCandidatePairId);
    }
  }
  if (selected.size > 1) return null;
  let pair;
  if (selected.size === 1) pair = byId.get([...selected][0]);
  else {
    const nominated = entries.filter(report => report.type === "candidate-pair" && report.nominated === true && report.state === "succeeded");
    if (nominated.length !== 1) return null;
    pair = nominated[0];
  }
  if (pair?.type !== "candidate-pair" || typeof pair.currentRoundTripTime !== "number" ||
      !Number.isFinite(pair.currentRoundTripTime) || pair.currentRoundTripTime < 0) return null;
  const local = byId.get(pair.localCandidateId);
  const remote = byId.get(pair.remoteCandidateId);
  if (local?.type !== "local-candidate" || remote?.type !== "remote-candidate") return null;
  return { pair, local, remote };
}

const LANE_LOCAL_ROUND_TRIP_SECONDS = 0.010;
const LANE_CANDIDATE_TYPES = ["host", "prflx", "srflx", "relay"];

// The route parallel lanes are for: the peers reach each other across the
// internet (a server-reflexive candidate on either side, or a round trip
// longer than a local network's). A relayed pair qualifies only when the
// caller allows it, because every lane is one more relay allocation.
export function isLaneRoute(reports, { allowRelay = false } = {}) {
  const route = selectedLaneRoute(reports);
  if (!route) return false;
  const types = [route.local.candidateType, route.remote.candidateType];
  if (!types.every(type => LANE_CANDIDATE_TYPES.includes(type))) return false;
  if (types.includes("relay")) return allowRelay === true;
  return types.includes("srflx") || route.pair.currentRoundTripTime > LANE_LOCAL_ROUND_TRIP_SECONDS;
}

export function readLaneRoute(peer, { allowRelay = false, timeoutMs = 250, setTimer = setTimeout, clearTimer = clearTimeout } = {}) {
  return new Promise(resolve => {
    let finished = false;
    let timer = null;
    const finish = (value) => {
      if (finished) return;
      finished = true;
      if (timer !== null) clearTimer(timer);
      resolve(value);
    };
    timer = setTimer(() => finish(false), timeoutMs);
    Promise.resolve().then(() => peer.getStats()).then(reports => finish(isLaneRoute(reports, { allowRelay }))).catch(() => finish(false));
  });
}

export function encodeLaneControl(message) {
  return LANE_MARKER_PREFIX + JSON.stringify(message);
}

// The control message carried by a string frame, or null when the frame is
// not a lane frame. A lane frame that is malformed throws: the peer and this
// side no longer agree on the stream.
export function parseLaneControl(frame) {
  if (typeof frame !== "string" || !frame.startsWith(LANE_MARKER_PREFIX)) return null;
  let message;
  try { message = JSON.parse(frame.slice(LANE_MARKER_PREFIX.length)); } catch (_) { message = null; }
  const offset = message?.at;
  const id = message?.id;
  const valid = message && typeof message === "object" && CONTROL_TYPES.includes(message.t) && (
    message.t === "begin" || message.t === "end"
      ? Number.isSafeInteger(offset) && offset >= 0
      : Number.isSafeInteger(id) && id >= 1 && id <= LANE_MAX_EXTRA && (
        message.t === "close" ||
        (message.t === "ice" ? message.c && typeof message.c === "object" && typeof message.c.candidate === "string"
          : typeof message.sdp === "string" && message.sdp.length > 0)));
  if (!valid) throw new Error("malformed lane control frame");
  return message;
}

export function frameLanePayload(offset, payload) {
  if (!Number.isSafeInteger(offset) || offset < 0) throw new RangeError("invalid lane frame offset");
  const frame = new Uint8Array(LANE_HEADER_BYTES + payload.byteLength);
  const view = new DataView(frame.buffer);
  view.setUint32(0, Math.floor(offset / 0x1_0000_0000));
  view.setUint32(4, offset % 0x1_0000_0000);
  frame.set(payload, LANE_HEADER_BYTES);
  return frame;
}

export function parseLaneFrame(data) {
  const buffer = data instanceof ArrayBuffer ? data : null;
  if (!buffer || buffer.byteLength <= LANE_HEADER_BYTES) throw new Error("malformed lane frame");
  const view = new DataView(buffer);
  const offset = view.getUint32(0) * 0x1_0000_0000 + view.getUint32(4);
  if (!Number.isSafeInteger(offset)) throw new Error("malformed lane frame");
  // A copy, so the payload is a whole ArrayBuffer like a frame read straight
  // off the primary channel (writers transfer or wrap it as such).
  return { offset, payload: buffer.slice(LANE_HEADER_BYTES) };
}

// Receiver side. Frames arrive in any order on any lane; `deliver` is called
// with each payload exactly once, in stream order, while a section is open.
export function createLaneReassembler({ deliver, limitBytes = LANE_REORDER_LIMIT_BYTES }) {
  if (typeof deliver !== "function") throw new TypeError("invalid lane reassembler configuration");
  const pending = new Map();
  let pendingBytes = 0;
  let frontier = 0;
  let open = false;
  let endAt = null;
  let draining = false;
  const drain = () => {
    if (draining || !open) return;
    draining = true;
    try {
      while (open) {
        if (endAt !== null && frontier >= endAt) break;
        const payload = pending.get(frontier);
        if (!payload) break;
        pending.delete(frontier);
        pendingBytes -= payload.byteLength;
        frontier += payload.byteLength;
        if (endAt !== null && frontier > endAt) throw new Error("lane frame crosses the end of its section");
        deliver(payload);
      }
    } finally { draining = false; }
  };
  return {
    begin(at) {
      if (open) throw new Error("lane section opened twice");
      if (at < frontier) throw new Error("lane section starts behind the stream");
      // Frames below the new start were delivered another way; drop them.
      for (const [offset, payload] of pending) {
        if (offset < at) { pending.delete(offset); pendingBytes -= payload.byteLength; }
      }
      frontier = at;
      open = true;
      endAt = null;
      drain();
    },
    end(at) {
      if (!open || endAt !== null) throw new Error("lane section closed twice");
      if (at < frontier) throw new Error("lane section ends behind the stream");
      endAt = at;
      drain();
    },
    // True once every byte of the section has been delivered; the section
    // is then closed and the primary channel reads as a plain stream again.
    finishIfComplete() {
      if (!open || endAt === null || frontier < endAt) return false;
      open = false;
      endAt = null;
      return true;
    },
    push(offset, payload) {
      if (offset < frontier || pending.has(offset)) return;
      // Outside a section the frontier says nothing about the stream: plain
      // messages pass the reassembler by. Only the buffered bytes are capped.
      if ((open && offset - frontier > limitBytes) || pendingBytes + payload.byteLength > limitBytes) {
        throw new Error("lane frame is outside the reorder window");
      }
      pending.set(offset, payload);
      pendingBytes += payload.byteLength;
      drain();
    },
    reset() {
      pending.clear();
      pendingBytes = 0;
      open = false;
      endAt = null;
    },
    get open() { return open; },
    get ending() { return open && endAt !== null; },
    get frontier() { return frontier; },
    get pendingBytes() { return pendingBytes; },
  };
}

// Receiver side of the primary channel. Every message read from it goes
// through `acceptPrimary`, every frame read from an extra lane through
// `acceptLane`. Outside a framed section messages pass straight to `forward`.
// Inside one, payload reaches `deliver` in stream order. After the section's
// `end` the primary's later messages wait until the lanes have delivered
// everything below that point, so a file boundary can never overtake the
// file's last bytes. Lane set-up frames are not part of the stream and go to
// `signal` at once.
export function createLaneReceiver({ deliver, forward, signal }) {
  if (typeof deliver !== "function" || typeof forward !== "function" || typeof signal !== "function") {
    throw new TypeError("invalid lane receiver configuration");
  }
  const reassembler = createLaneReassembler({ deliver });
  let held = null;
  const primary = (data) => {
    const control = typeof data === "string" ? parseLaneControl(data) : null;
    if (control && control.t !== "begin" && control.t !== "end") { signal(control); return; }
    if (held) { held.push(data); return; }
    if (control?.t === "begin") { reassembler.begin(control.at); return; }
    if (control?.t === "end") { reassembler.end(control.at); held = []; return; }
    if (!reassembler.open) { forward(data); return; }
    if (typeof data === "string") throw new Error("unexpected message inside a lane section");
    const frame = parseLaneFrame(data);
    reassembler.push(frame.offset, frame.payload);
  };
  const settle = () => {
    while (held && reassembler.finishIfComplete()) {
      const replay = held;
      held = null;
      for (let index = 0; index < replay.length; index++) {
        primary(replay[index]);
        // A replayed `end` starts holding again: the rest keeps its order.
        if (held) { for (index++; index < replay.length; index++) held.push(replay[index]); }
      }
    }
  };
  return {
    acceptPrimary(data) { primary(data); settle(); },
    acceptLane(data) {
      const frame = parseLaneFrame(data);
      reassembler.push(frame.offset, frame.payload);
      settle();
    },
    reset() { reassembler.reset(); held = null; },
    get framed() { return reassembler.open; },
    get holding() { return held !== null; },
    get pendingBytes() { return reassembler.pendingBytes; },
  };
}

// Sender side. Looks like one data channel to the payload loop
// (`channel.send`, `channel.bufferedAmount`, `channel.readyState`) and spreads
// frames over whichever lanes have room, so a faster lane simply takes more.
//
// Each lane may hold at most `outstandingMax` bytes the receiver has not
// consumed yet. Without that bound a connection on a clean path grows its
// congestion window until the browser itself discards packets on send, and
// every lane then stalls at once. Every copy of a frame counts against the
// lane it went out on until the receiver consumes it, so a lane whose frame
// was hedged elsewhere does not look idle.
//
// Frames are kept until the receiver has consumed past them: a lane that
// dies, or one that stalls while holding the oldest frame, gets its frames
// sent again elsewhere. Duplicates are dropped by the reassembler. Where a
// frame may go follows the two protocol-2 rules at the top of this file.
// When a frame that must be sent again has nowhere it may go, `stuck` turns
// true and the transfer has to resume.
export function createLaneScheduler({ primary, getConsumed, bufferedHigh = LANE_BUFFERED_HIGH,
  bufferedLow = LANE_BUFFERED_LOW, outstandingMax = LANE_OUTSTANDING_BYTES, hedgeMs = LANE_HEDGE_MS,
  hedgeMaxMs = LANE_HEDGE_MAX_MS, now = () => performance.now() }) {
  if (!primary || typeof getConsumed !== "function") throw new TypeError("invalid lane scheduler configuration");
  const lanes = [{ id: 0, channel: primary, outstanding: 0 }];
  const retained = new Map();
  const waiters = new Set();
  let next = 0;
  let sectionStart = 0;
  // Frames below this offset belong to a section whose `end` has gone out.
  let closedBefore = 0;
  let lastConsumed = -1;
  let lastConsumedAt = 0;
  let lastHedgeAt = 0;
  // Bytes per millisecond the receiver consumes, taken over windows of at
  // least a second: credit arrives in bursts when a late frame releases a
  // run of buffered ones, and a per-credit rate read that as a fast path.
  let consumedRate = 0;
  let rateWindowAt = 0;
  let rateWindowConsumed = -1;
  let hedged = 0;
  let resent = 0;
  let stuck = false;
  let closed = false;
  const usable = lane => lane.channel.readyState === "open";
  const allowed = (lane, entry) => lane.id === 0
    ? entry.offset >= closedBefore
    : getConsumed() > entry.sectionStart;
  // The lane a new frame goes to: allowed, under its bound, with the
  // shortest local queue; among equals, the one holding the least.
  const pick = (entry) => {
    let best = null;
    for (const lane of lanes) {
      if (!usable(lane) || lane.outstanding >= outstandingMax || !allowed(lane, entry)) continue;
      const queued = lane.channel.bufferedAmount;
      if (!best || queued < best.channel.bufferedAmount ||
          (queued === best.channel.bufferedAmount && lane.outstanding < best.outstanding)) best = lane;
    }
    return best;
  };
  // The lane a frame that must go out again goes to: allowed, not already
  // carrying a copy, the least loaded first.
  const pickOther = (entry) => {
    let best = null;
    for (const lane of lanes) {
      if (!usable(lane) || entry.holders.has(lane) || !allowed(lane, entry)) continue;
      if (!best || lane.outstanding < best.outstanding) best = lane;
    }
    return best;
  };
  const wake = () => {
    const pending = [...waiters];
    waiters.clear();
    for (const waiter of pending) waiter();
  };
  const release = (entry) => {
    for (const lane of entry.holders) lane.outstanding -= entry.bytes;
    entry.holders.clear();
  };
  const prune = () => {
    const consumed = getConsumed();
    const time = now();
    if (consumed !== lastConsumed) { lastConsumed = consumed; lastConsumedAt = time; }
    if (rateWindowConsumed < 0) { rateWindowConsumed = consumed; rateWindowAt = time; }
    else if (time - rateWindowAt >= LANE_RATE_WINDOW_MS) {
      const rate = (consumed - rateWindowConsumed) / (time - rateWindowAt);
      consumedRate = consumedRate > 0 ? (consumedRate + rate) / 2 : rate;
      rateWindowConsumed = consumed;
      rateWindowAt = time;
    }
    for (const [offset, entry] of retained) {
      if (offset + entry.bytes > consumed) break;
      retained.delete(offset);
      release(entry);
    }
  };
  const sendOn = (lane, entry) => {
    lane.channel.send(entry.frame);
    entry.holders.add(lane);
    lane.outstanding += entry.bytes;
    entry.sentAt = now();
  };
  // How long the oldest frame may go unconsumed before a second copy is
  // worth sending: a few times what one frame takes on one lane right now.
  const hedgeDelay = (entry) => {
    if (!(consumedRate > 0)) return hedgeMs;
    let open = 0;
    for (const lane of lanes) if (usable(lane)) open++;
    const expected = entry.bytes * Math.max(1, open) / consumedRate;
    return Math.min(hedgeMaxMs, Math.max(hedgeMs, LANE_HEDGE_FRAME_TIMES * expected));
  };
  const onLow = () => wake();
  const watch = lane => {
    lane.channel.bufferedAmountLowThreshold = bufferedLow;
    lane.channel.addEventListener("bufferedamountlow", onLow);
  };
  const primaryLowThreshold = primary.bufferedAmountLowThreshold;
  watch(lanes[0]);
  const probe = () => ({ offset: next, sectionStart });
  const channel = {
    get readyState() { return primary.readyState; },
    // What the payload loop compares with `bufferedHigh`: the queue of the
    // lane the next frame would go to, or "full" when no lane may take it.
    get bufferedAmount() {
      const lane = pick(probe());
      return lane ? lane.channel.bufferedAmount : Number.MAX_SAFE_INTEGER;
    },
    send(payload) {
      if (closed) throw new Error("transfer aborted");
      const entry = { offset: next, sectionStart, frame: frameLanePayload(next, payload), bytes: payload.byteLength,
        holders: new Set(), sentAt: 0 };
      // The loop only sends after `bufferedAmount` showed room; a lane that
      // closed in between leaves any lane the frame may still go to.
      const lane = pick(entry) ?? pickOther(entry);
      if (!lane) throw new Error("channel closed mid-transfer");
      // Map iteration is insertion order and offsets only grow, so the
      // oldest unconsumed frame is always first.
      retained.set(next, entry);
      next += payload.byteLength;
      sendOn(lane, entry);
    },
  };
  return {
    channel,
    bufferedHigh,
    // Opens a framed section at stream offset `at`.
    begin(at) { next = at; sectionStart = at; lastConsumed = -1; rateWindowConsumed = -1; },
    // The section's `end` is about to go out on the primary channel: none
    // of its frames may follow it there.
    end() { closedBefore = next; },
    get position() { return next; },
    get stuck() { return stuck; },
    addLane(id, laneChannel) {
      if (closed || lanes.some(lane => lane.id === id)) return;
      const lane = { id, channel: laneChannel, outstanding: 0 };
      lanes.push(lane);
      watch(lane);
      wake();
    },
    // A lane is gone: whatever it carried that the receiver has not consumed
    // and that has no other copy in flight goes out again elsewhere.
    removeLane(id) {
      const index = lanes.findIndex(lane => lane.id === id);
      if (index <= 0) return;
      const gone = lanes[index];
      gone.channel.removeEventListener("bufferedamountlow", onLow);
      lanes.splice(index, 1);
      if (closed) return;
      prune();
      for (const entry of retained.values()) {
        if (!entry.holders.delete(gone)) continue;
        gone.outstanding -= entry.bytes;
        if (entry.holders.size) continue;
        const lane = pickOther(entry);
        if (!lane) { stuck = true; continue; }
        sendOn(lane, entry);
        resent++;
      }
      wake();
    },
    // The receiver's consumed count moved: frames below it are released
    // and their lanes have room again.
    noteConsumed() {
      if (closed) return;
      prune();
      wake();
    },
    // Run on a timer while frames are outstanding.
    tick() {
      if (closed) return;
      prune();
      const first = retained.entries().next().value;
      if (!first) return;
      const [offset, entry] = first;
      const time = now();
      // Only when later frames are already out: otherwise the path is just
      // slow and a second copy would add load without unblocking anything.
      const blocking = next - (offset + entry.bytes) >= bufferedLow;
      const delay = hedgeDelay(entry);
      if (!blocking || time - lastConsumedAt < delay || time - entry.sentAt < delay || time - lastHedgeAt < delay) return;
      const lane = pickOther(entry);
      if (!lane) return;
      lastHedgeAt = time;
      sendOn(lane, entry);
      hedged++;
    },
    // Resolves when the payload loop may try again: a lane's queue drained,
    // the receiver consumed, a lane joined; or after `pollMs` so the caller
    // can re-check liveness.
    waitForRoom({ pollMs = 50, setTimer = setTimeout, clearTimer = clearTimeout } = {}) {
      const lane = pick(probe());
      if ((lane && lane.channel.bufferedAmount <= bufferedLow) || stuck) return Promise.resolve();
      return new Promise(resolve => {
        let timer = null;
        const done = () => {
          waiters.delete(done);
          if (timer !== null) clearTimer(timer);
          resolve();
        };
        waiters.add(done);
        timer = setTimer(done, pollMs);
      });
    },
    get outstandingFrames() { prune(); return retained.size; },
    get laneCount() { return lanes.filter(usable).length; },
    get stats() { return { lanes: lanes.filter(usable).length, hedged, resent }; },
    close() {
      if (closed) return;
      closed = true;
      for (const lane of lanes) lane.channel.removeEventListener("bufferedamountlow", onLow);
      // The plain payload loop reads the primary channel with its own mark.
      try { primary.bufferedAmountLowThreshold = primaryLowThreshold; } catch (_) {}
      retained.clear();
      wake();
    },
  };
}

// Offering side of the extra connections. `sendControl` writes a LANE frame
// on the primary channel; `handleControl` takes the peer's. `ready` settles
// once every lane's offer has been written (or given up on), so the caller
// can put them on the primary channel ahead of the payload: on a slow route
// a megabyte of queued payload is seconds of delay for anything behind it.
export function createSendLanes({ count, configuration, sendControl, onOpen, onClosed,
  createPeerConnection = config => new RTCPeerConnection(config), openTimeoutMs = LANE_OPEN_TIMEOUT_MS,
  gatherMs = LANE_OFFER_GATHER_MS, retryDelayMs = LANE_RETRY_DELAY_MS, setTimer = setTimeout, clearTimer = clearTimeout }) {
  const lanes = new Map();
  const attempts = new Map();
  const retries = new Map();
  let closed = false;
  // Resolves when the connection has finished gathering candidates, or
  // after `gatherMs`, whichever is first.
  const gathered = (pc) => new Promise((resolve) => {
    if (pc.iceGatheringState === "complete") { resolve(); return; }
    let timer = null;
    const done = () => {
      if (timer !== null) clearTimer(timer);
      pc.removeEventListener?.("icegatheringstatechange", check);
      resolve();
    };
    const check = () => { if (pc.iceGatheringState === "complete") done(); };
    pc.addEventListener?.("icegatheringstatechange", check);
    timer = setTimer(done, gatherMs);
  });
  const drop = (id, { notifyPeer = true } = {}) => {
    const lane = lanes.get(id);
    if (!lane) return;
    lanes.delete(id);
    clearTimer(lane.timer);
    try { lane.channel.close(); } catch (_) {}
    try { lane.pc.close(); } catch (_) {}
    if (notifyPeer && !closed && lane.offered) { try { sendControl({ t: "close", id }); } catch (_) {} }
    if (lane.opened) { onClosed?.(id); return; }
    // It never carried anything: one more attempt, a little later.
    if (closed || (attempts.get(id) ?? 0) >= 2 || retries.has(id)) return;
    retries.set(id, setTimer(() => {
      retries.delete(id);
      if (!closed) start(id).catch(() => drop(id));
    }, retryDelayMs));
  };
  const start = async (id) => {
    attempts.set(id, (attempts.get(id) ?? 0) + 1);
    const pc = createPeerConnection(configuration);
    const channel = pc.createDataChannel("filester-lane", { ordered: true });
    channel.binaryType = "arraybuffer";
    const lane = { pc, channel, opened: false, offered: false, remoteSet: false, candidates: [], timer: null };
    lanes.set(id, lane);
    lane.timer = setTimer(() => { if (!lane.opened) drop(id); }, openTimeoutMs);
    pc.onicecandidate = (event) => {
      // Candidates found before the offer goes out travel inside it.
      if (closed || lanes.get(id) !== lane || !event.candidate || !lane.offered) return;
      try { sendControl({ t: "ice", id, c: event.candidate.toJSON() }); } catch (_) {}
    };
    pc.onconnectionstatechange = () => {
      if (pc.connectionState === "failed" || pc.connectionState === "closed") drop(id);
    };
    channel.onopen = () => {
      if (closed || lanes.get(id) !== lane) return;
      lane.opened = true;
      clearTimer(lane.timer);
      onOpen?.(id, channel);
    };
    channel.onclose = () => drop(id);
    await pc.setLocalDescription(await pc.createOffer());
    await gathered(pc);
    if (closed || lanes.get(id) !== lane) return;
    lane.offered = true;
    sendControl({ t: "offer", id, sdp: pc.localDescription.sdp });
  };
  const offers = [];
  for (let id = 1; id <= count; id++) offers.push(start(id).catch(() => drop(id)));
  return {
    ready: Promise.all(offers).then(() => {}),
    handleControl(message) {
      const lane = lanes.get(message.id);
      if (closed || !lane) return;
      if (message.t === "close") return drop(message.id, { notifyPeer: false });
      if (message.t === "answer") {
        lane.pc.setRemoteDescription({ type: "answer", sdp: message.sdp }).then(() => {
          lane.remoteSet = true;
          for (const candidate of lane.candidates.splice(0)) lane.pc.addIceCandidate(candidate).catch(() => {});
        }).catch(() => drop(message.id));
      } else if (message.t === "ice") {
        if (lane.remoteSet) lane.pc.addIceCandidate(message.c).catch(() => {});
        else lane.candidates.push(message.c);
      }
    },
    get size() { return lanes.size; },
    close() {
      if (closed) return;
      closed = true;
      for (const timer of retries.values()) clearTimer(timer);
      retries.clear();
      for (const id of [...lanes.keys()]) drop(id, { notifyPeer: false });
    },
  };
}

// Answering side: one connection per offer the peer sends, each feeding
// `onFrame` with the raw frames of its data channel.
export function createReceiveLanes({ limit, configuration, sendControl, onFrame,
  createPeerConnection = config => new RTCPeerConnection(config) }) {
  const lanes = new Map();
  let closed = false;
  const drop = (id, { notifyPeer = true } = {}) => {
    const lane = lanes.get(id);
    if (!lane) return;
    lanes.delete(id);
    try { lane.pc.close(); } catch (_) {}
    if (notifyPeer && !closed) { try { sendControl({ t: "close", id }); } catch (_) {} }
  };
  const accept = async (id, sdp) => {
    const pc = createPeerConnection(configuration);
    const lane = { pc, candidates: [], remoteSet: false };
    lanes.set(id, lane);
    pc.onicecandidate = (event) => {
      if (closed || lanes.get(id) !== lane || !event.candidate) return;
      try { sendControl({ t: "ice", id, c: event.candidate.toJSON() }); } catch (_) {}
    };
    pc.onconnectionstatechange = () => {
      if (pc.connectionState === "failed" || pc.connectionState === "closed") drop(id);
    };
    pc.ondatachannel = (event) => {
      const channel = event.channel;
      channel.binaryType = "arraybuffer";
      channel.onmessage = (message) => {
        if (closed || lanes.get(id) !== lane) return;
        onFrame(message.data);
      };
      channel.onclose = () => drop(id);
    };
    await pc.setRemoteDescription({ type: "offer", sdp });
    lane.remoteSet = true;
    for (const candidate of lane.candidates.splice(0)) pc.addIceCandidate(candidate).catch(() => {});
    await pc.setLocalDescription(await pc.createAnswer());
    if (closed || lanes.get(id) !== lane) return;
    sendControl({ t: "answer", id, sdp: pc.localDescription.sdp });
  };
  return {
    handleControl(message) {
      if (closed) return;
      if (message.t === "offer") {
        if (lanes.has(message.id) || lanes.size >= limit) return;
        accept(message.id, message.sdp).catch(() => drop(message.id));
        return;
      }
      const lane = lanes.get(message.id);
      if (!lane) return;
      if (message.t === "close") drop(message.id, { notifyPeer: false });
      else if (message.t === "ice") {
        if (lane.remoteSet) lane.pc.addIceCandidate(message.c).catch(() => {});
        else lane.candidates.push(message.c);
      }
    },
    get size() { return lanes.size; },
    close() {
      if (closed) return;
      closed = true;
      for (const id of [...lanes.keys()]) drop(id, { notifyPeer: false });
    },
  };
}
