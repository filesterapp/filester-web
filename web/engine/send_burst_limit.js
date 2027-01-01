// SPDX-License-Identifier: AGPL-3.0-only

export const SEND_BURST_LIMIT_BYTES = 1024 * 1024;
export const NEGOTIATED_RECEIVE_BATCH_BYTES = 256 * 1024;
export const NEGOTIATED_SEND_BURST_LIMIT_BYTES = 512 * 1024;

export function selectSendBurstLimit({ requestedBatchBytes, confirmedBatchBytes, flowControl }) {
  return requestedBatchBytes === NEGOTIATED_RECEIVE_BATCH_BYTES &&
    confirmedBatchBytes === NEGOTIATED_RECEIVE_BATCH_BYTES && flowControl === 1
    ? NEGOTIATED_SEND_BURST_LIMIT_BYTES : SEND_BURST_LIMIT_BYTES;
}

export function hasChromiumBrand(userAgentData) {
  try {
    const brands = userAgentData?.brands;
    return Array.isArray(brands) && brands.length > 0 &&
      brands.every(entry => entry && typeof entry.brand === "string" && entry.brand.length > 0 && typeof entry.version === "string" && entry.version.length > 0) &&
      brands.some(entry => entry.brand === "Chromium");
  } catch (_) { return false; }
}

export function observeSendBurstRoute(peer, credit) {
  let transport;
  let stop;
  try {
    transport = peer.sctp?.transport?.iceTransport;
    if (!transport || !("onselectedcandidatepairchange" in transport) ||
        typeof transport.addEventListener !== "function" || typeof transport.removeEventListener !== "function") return null;
    let active = true;
    const changed = () => {
      if (!active) return;
      credit.disableSoftLimit();
      stop();
    };
    stop = () => {
      if (!active) return;
      active = false;
      transport.removeEventListener("selectedcandidatepairchange", changed);
    };
    transport.addEventListener("selectedcandidatepairchange", changed);
    return stop;
  } catch (_) {
    try { stop?.(); } catch (_) {}
    return null;
  }
}

const LOW_LATENCY_ROUND_TRIP_SECONDS = 0.010;
const DIRECT_CANDIDATE_TYPES = ["host", "prflx"];
const KNOWN_CANDIDATE_TYPES = ["host", "prflx", "srflx", "relay"];

// The one unambiguous selected candidate pair with its endpoints, or null when
// the report is malformed, ambiguous or lacks a numeric round-trip time.
function selectedSendRoute(reports) {
  const entries = Array.isArray(reports) ? reports : reports && typeof reports.values === "function" ? [...reports.values()] : null;
  if (!entries) return null;
  const byId = new Map();
  const selectedIds = new Set();
  for (const report of entries) {
    if (!report || typeof report.id !== "string" || !report.id || byId.has(report.id)) return null;
    byId.set(report.id, report);
    if (report.type !== "transport" || report.selectedCandidatePairId == null) continue;
    if (typeof report.selectedCandidatePairId !== "string" || !report.selectedCandidatePairId) return null;
    selectedIds.add(report.selectedCandidatePairId);
  }
  if (selectedIds.size > 1) return null;
  let pair;
  if (selectedIds.size === 1) {
    pair = byId.get([...selectedIds][0]);
    if (pair?.state !== "succeeded" && !(pair?.state === "in-progress" && pair.nominated === true && pair.writable === true)) return null;
  } else {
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

// "low-latency": direct host/prflx pair, round trip at most 10 ms, on TCP (or
//   UDP when allowed) — the route the fixed outstanding limit was measured on.
// "wide-area": a relayed or server-reflexive pair, or any pair with a longer
//   round trip — the route the adaptive limit is for.
// "unknown": anything unreadable or unclassified; no limit is installed.
export function classifySendRoute(reports, { allowUdp = false } = {}) {
  const route = selectedSendRoute(reports);
  if (!route) return "unknown";
  const { pair, local, remote } = route;
  if (!KNOWN_CANDIDATE_TYPES.includes(local.candidateType) || !KNOWN_CANDIDATE_TYPES.includes(remote.candidateType)) return "unknown";
  const direct = DIRECT_CANDIDATE_TYPES.includes(local.candidateType) && DIRECT_CANDIDATE_TYPES.includes(remote.candidateType);
  if (!direct || pair.currentRoundTripTime > LOW_LATENCY_ROUND_TRIP_SECONDS) return "wide-area";
  const tcp = local.protocol === "tcp" && remote.protocol === "tcp";
  const udp = local.protocol === "udp" && remote.protocol === "udp";
  return tcp || (allowUdp === true && udp) ? "low-latency" : "unknown";
}

export function isLowLatencyDirectRoute(reports, { allowUdp = false } = {}) {
  return classifySendRoute(reports, { allowUdp }) === "low-latency";
}

export function readSendRouteClass(peer, { allowUdp = false, timeoutMs = 50, setTimer = setTimeout, clearTimer = clearTimeout } = {}) {
  return new Promise(resolve => {
    let finished = false;
    let timer = null;
    const finish = routeClass => {
      if (finished) return;
      finished = true;
      if (timer !== null) clearTimer(timer);
      resolve(routeClass);
    };
    timer = setTimer(() => finish("unknown"), timeoutMs);
    Promise.resolve().then(() => peer.getStats()).then(reports => finish(classifySendRoute(reports, { allowUdp }))).catch(() => finish("unknown"));
  });
}

export function readSendBurstEligibility(peer, options = {}) {
  return readSendRouteClass(peer, options).then(routeClass => routeClass === "low-latency");
}
