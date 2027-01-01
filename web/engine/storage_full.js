// SPDX-License-Identifier: AGPL-3.0-only

// The receiving device has no room left: the one receive failure the sender
// cannot see for itself. Without a word from the receiver the closed channel
// looks like a network problem, and the sender reconnects in vain and then
// blames the network.

export const RECEIVER_STORAGE_FULL = "not enough free storage space on this device";
export const PEER_STORAGE_FULL = "the receiving device ran out of storage space";

// Chrome: "No space available for this operation"; Firefox and Safari raise a
// QuotaExceededError. The storage worker passes on the message only.
export function isStorageFull(error) {
  if (!error) return false;
  if (error.name === "QuotaExceededError") return true;
  return /no space|not enough (?:free )?(?:storage )?space|quota (?:has been |was )?exceeded|exceeded the quota/i.test(String(error.message || error));
}

export function storageFullNotice(sessionId) {
  return JSON.stringify({ receiveFailed: "storage", sessionId });
}

export function isStorageFullNotice(env, sessionId) {
  return !!env && env.receiveFailed === "storage" && env.sessionId === sessionId;
}
