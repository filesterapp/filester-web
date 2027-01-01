// SPDX-License-Identifier: AGPL-3.0-only

// Relay (TURN) credentials, for networks where no direct connection is
// possible. The server hands them out only when its operator configured a
// relay. What a relay carries stays encrypted between the two browsers.

import { DIRECT_P2P_FAILURE } from "./protocol.js";

// Credentials are asked for again once this little of their life is left: a
// relayed transfer that outlives them breaks off.
const HEADROOM_MS = 2 * 60 * 60 * 1000;

let session = null;
let cache = null; // { token, tiers, goodUntil }
let inflight = null; // { token, promise }

/** The page's current { code, sessionToken }; the server asks for both. */
export function setTurnSession(next) {
  session = next;
}

const entry = (raw) =>
  Array.isArray(raw?.urls) && raw.urls.length && raw.username && raw.credential
    ? [{ urls: raw.urls, username: raw.username, credential: raw.credential }]
    : [];

async function load({ code, sessionToken }) {
  let res;
  try {
    res = await fetch("/signal/turn-credentials", {
      headers: { "X-Session-Code": code, "X-Session-Token": sessionToken },
      signal: AbortSignal.timeout(4000),
    });
  } catch (_) {
    throw new Error("relay credentials failed — check your connection");
  }
  if (!res.ok) throw new Error(`relay credentials failed (HTTP ${res.status})`);
  const body = await res.json();
  const tiers = { primary: entry(body.primary), escalation: entry(body.escalation) };
  const goodUntil = Date.now() + Math.max(0, Number(body.ttlSeconds) * 1000 - HEADROOM_MS);
  return { tiers, goodUntil };
}

// Without a relay on this server, what failed is the direct connection.
function usable(tiers) {
  if (!tiers.primary.length && !tiers.escalation.length) throw new Error(DIRECT_P2P_FAILURE);
  return tiers;
}

/** Resolves to { primary, escalation }, each a list of RTCIceServer. */
export function fetchTurnTiers() {
  const current = session;
  if (!current) return Promise.reject(new Error(DIRECT_P2P_FAILURE));
  const token = current.sessionToken;
  if (cache?.token === token && Date.now() < cache.goodUntil) return Promise.resolve().then(() => usable(cache.tiers));
  if (inflight?.token === token) return inflight.promise;
  const promise = load(current)
    .then(({ tiers, goodUntil }) => {
      cache = { token, tiers, goodUntil };
      return usable(tiers);
    })
    .finally(() => {
      if (inflight?.promise === promise) inflight = null;
    });
  inflight = { token, promise };
  return promise;
}
