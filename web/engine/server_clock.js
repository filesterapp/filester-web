// SPDX-License-Identifier: AGPL-3.0-only

// This computer's clock can be wrong by minutes or, with a wrong time zone,
// by an hour. Times from the server are therefore moved to this clock before
// anything compares them with Date.now(): otherwise a fast clock takes a
// fresh code or an open send session for expired.

// Below this the clock is right enough, and nothing is changed.
const TOLERANCE_MS = 2_000;

let ahead = 0; // how far this clock is ahead of the server's, in ms

/** The server's time (ISO), as it just answered. Missing or odd: ignored. */
export function noteServerNow(iso, nowMs = Date.now()) {
  const server = typeof iso === "string" ? Date.parse(iso) : Number.NaN;
  if (!Number.isFinite(server)) return;
  const difference = nowMs - server;
  ahead = Math.abs(difference) > TOLERANCE_MS ? difference : 0;
}

/** A server time (ISO) as a Date on this computer's clock. */
export function localTime(iso) {
  return new Date(new Date(iso).getTime() + ahead);
}

/** A time of this clock (ms) as the server would write it. */
export function serverIso(localMs) {
  return new Date(localMs - ahead).toISOString();
}
