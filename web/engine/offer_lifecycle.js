// SPDX-License-Identifier: AGPL-3.0-only

// Pure wall-clock helpers shared by the browser sender and receiver.

export function createFixedOfferDeadline(firstPublishAtMs, answerWaitMs) {
  const deadlineMs = firstPublishAtMs + answerWaitMs;
  return Object.freeze({
    deadlineMs,
    expiresAt: new Date(deadlineMs).toISOString(),
  });
}

export function resolveIncomingOfferDeadline(
  expiresAt,
  receivedAtMs,
  answerWaitMs,
) {
  const parsed =
    typeof expiresAt === "string" ? Date.parse(expiresAt) : Number.NaN;
  const fallbackDeadline = receivedAtMs + answerWaitMs;
  // Legacy/malformed offers get one deadline derived from their first receipt.
  // A valid peer deadline is still capped to the same protocol window so it
  // cannot keep an Accept card alive longer than a legacy offer.
  return Number.isFinite(parsed)
    ? Math.min(parsed, fallbackDeadline)
    : fallbackDeadline;
}

export function isOfferDeadlineExpired(deadlineMs, nowMs) {
  return !Number.isFinite(deadlineMs) || nowMs >= deadlineMs;
}
