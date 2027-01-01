// SPDX-License-Identifier: AGPL-3.0-only

// Byte resume: the marker that says how far a receiver has got, and how a
// sender continues from it.

export const RESUME_MARKER_PREFIX = "__FILESTER_RESUME__";
export const MAX_RESUME_ATTEMPTS = 3;
export const RESUME_ACK_TIMEOUT_MS = 5_000;

function resumeInteger(value) {
  if (typeof value !== "number" || !Number.isFinite(value)) return null;
  const integer = Math.trunc(value);
  return Number.isSafeInteger(integer) && integer >= 0 ? integer : null;
}

export function formatResumeMarker(fileIndex, offset) {
  const index = resumeInteger(fileIndex);
  const position = resumeInteger(offset);
  if (index === null || position === null) throw new RangeError("invalid resume offset");
  return `${RESUME_MARKER_PREFIX}${JSON.stringify({
    i: index,
    off: position,
  })}`;
}

export function parseResumeMarker(text) {
  if (typeof text !== "string" || !text.startsWith(RESUME_MARKER_PREFIX)) {
    return null;
  }
  try {
    const decoded = JSON.parse(text.slice(RESUME_MARKER_PREFIX.length));
    if (!decoded || typeof decoded.i !== "number" || typeof decoded.off !== "number") {
      return null;
    }
    const index = resumeInteger(decoded.i);
    const offset = resumeInteger(decoded.off);
    if (index === null || offset === null) return null;
    return { i: index, off: offset };
  } catch (_) {
    return null;
  }
}

export function capsHaveResume(caps) {
  if (typeof caps !== "string") return false;
  return caps.split(",").some((tok) => tok.trim() === "resume");
}

export function resumeStoreName(sessionId, index) {
  return `filester-resume-${sessionId}-${resumeInteger(index) ?? 0}`;
}

// A reconnect that opened but never heard the receiver's offset. Retrying is
// safe; sending from 0 into an appending receiver is not.
export const RESUME_OFFSET_MISSING =
  "the receiver did not report a resume offset";

export function isResumeableFailure(err) {
  const msg = err && err.message ? err.message : String(err || "");
  return /stalled|channel closed|dropped mid-transfer|connection dropped|did not report a resume offset/i.test(
    msg,
  );
}

export function planResumeSend(cursor, sizes) {
  const list = Array.isArray(sizes) ? sizes : [];
  let i = resumeInteger(cursor && cursor.i) ?? 0;
  let off = resumeInteger(cursor && cursor.off) ?? 0;
  if (!list.length) {
    return { i: 0, off: 0, sent: 0, remaining: 0 };
  }
  if (i >= list.length) {
    i = list.length - 1;
    off = list[i];
  } else if (off > list[i]) {
    off = list[i];
  }
  let sent = 0;
  for (let j = 0; j < i; j++) sent += list[j];
  sent += off;
  const total = list.reduce((a, b) => a + b, 0);
  return { i, off, sent, remaining: total - sent };
}

export function firstIncompleteCursor(expected, flushed) {
  const sizes = Array.isArray(expected) ? expected : [];
  const have = Array.isArray(flushed) ? flushed : [];
  if (!sizes.length) return { i: 0, off: 0 };
  for (let i = 0; i < sizes.length; i++) {
    const got = i < have.length ? have[i] : 0;
    const size = sizes[i];
    if (size <= 0 || got < size) {
      let off = got;
      if (off < 0) off = 0;
      if (off > size) off = size;
      return { i, off };
    }
  }
  return { i: sizes.length - 1, off: sizes[sizes.length - 1] };
}

export function shouldAttemptByteResume({
  peerResumeCapable = false,
  attempts = 0,
  maxAttempts = MAX_RESUME_ATTEMPTS,
  cancelled = false,
  completed = false,
  failed = false,
} = {}) {
  if (!peerResumeCapable || cancelled || completed || failed) return false;
  return attempts < maxAttempts;
}
