// SPDX-License-Identifier: AGPL-3.0-only

// Texts and links start with the self-hosted relay next to the direct path.
//
// A snippet carries a few hundred bytes, so which path carries it hardly
// matters, while waiting out a direct path nobody answers (the pair probe,
// then the relay restart) costs seconds. So a text or link send puts the
// self-hosted (primary) relay tier in its peer connection from the start,
// with iceTransportPolicy "all": ICE takes whichever pair connects first and
// a working direct pair still wins on priority. Files never do this: they
// must stay on the LAN path, and the lanes logic reads the route. The
// escalation tier stays a post-failure stage.
//
// Nothing new goes on the wire: a receiver just sees relay candidates among
// the sender's, as it does after a relay restart, so every receiver version
// pairs with them.

import { snippetOfferKind } from "./snippet.js";

/** Longest a text or link send waits for relay credentials before its peer
 * connection is created. */
export const START_RELAY_FETCH_WAIT_MS = 1_500;

/** Whether a send of these File objects starts with the relay: only one
 * text or link a receiver shows in place (`filesterKind`, see snippet.js). */
export function startsWithRelay(files) {
  if (!Array.isArray(files)) return false;
  return snippetOfferKind(files.map((f) => ({ kind: f?.filesterKind, size: f?.size }))) !== null;
}

/** The primary tier of fetched relay tiers, never the escalation tier. */
export function startRelayServers(tiers) {
  return Array.isArray(tiers?.primary) ? tiers.primary.slice() : [];
}

/**
 * The relay servers to start a send of `files` with: [] for files, and for
 * a snippet whose credentials fail or take longer than `waitMs` (it then
 * starts direct-only and keeps the staged fallback).
 * @param {File[]} files
 * @param {() => Promise<{primary: object[], escalation: object[]}>} fetchTiers
 */
export async function fetchStartRelayServers(files, fetchTiers, { waitMs = START_RELAY_FETCH_WAIT_MS } = {}) {
  if (!startsWithRelay(files)) return [];
  let timer = null;
  try {
    const tiers = await Promise.race([
      Promise.resolve().then(fetchTiers),
      new Promise((resolve) => { timer = setTimeout(() => resolve(null), waitMs); }),
    ]);
    return startRelayServers(tiers);
  } catch (_) {
    return [];
  } finally {
    clearTimeout(timer);
  }
}

/** `base` with `servers` added to its ICE servers (policy unchanged). */
export function withStartRelay(base, servers) {
  if (!servers || !servers.length) return base;
  return { ...base, iceServers: [...(base.iceServers || []), ...servers] };
}
