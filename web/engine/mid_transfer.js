// SPDX-License-Identifier: AGPL-3.0-only

// Mid-transfer ICE / data-channel verdicts.
//
// ICE "disconnected" (and even "failed") is a path signal, not a proof that
// SCTP has died. Chrome can sit in disconnected for tens of seconds while
// chunks still arrive — failing on that paints "the connection dropped
// mid-transfer" on the receiver while the sender is still writing. These
// helpers are the shared policy for that distinction.

/**
 * Whether a mid-transfer ICE grace timer should fail the transfer.
 * @param {{
 *   cancelled?: boolean,
 *   pathRecovered?: boolean,
 *   dcOpen?: boolean,
 *   lastProgressAt?: number,
 *   now: number,
 *   graceMs: number,
 * }} opts
 */
export function shouldFailMidTransferGrace({
  cancelled = false,
  pathRecovered = false,
  dcOpen = false,
  lastProgressAt = 0,
  now,
  graceMs,
} = {}) {
  if (cancelled || pathRecovered) return false;
  // Live SCTP: ICE can look down while the data channel is still delivering.
  // Recheck after another grace; don't kill a working transfer.
  if (dcOpen && lastProgressAt > 0 && now - lastProgressAt < graceMs) {
    return false;
  }
  return true;
}

/**
 * DataChannel `error` is only fatal once the channel is no longer open.
 * Chrome/Safari fire error on transient SCTP pressure without closing.
 * @param {string | null | undefined} readyState
 */
export function isDataChannelDeath(readyState) {
  return readyState === "closing" || readyState === "closed";
}
