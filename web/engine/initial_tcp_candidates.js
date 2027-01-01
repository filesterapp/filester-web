// SPDX-License-Identifier: AGPL-3.0-only

export const NATIVE_FAST_PATH_MIN_BYTES = 4 * 1024 * 1024;
export const NATIVE_SEND_ADMISSION_MIN_BYTES = 2 * 1024 * 1024;
export const NATIVE_TCP_COMPATIBILITY_MIN_BYTES = 64 * 1024 * 1024;

export function isNativeFastPathSize(bytes) {
  return Number.isSafeInteger(bytes) && bytes >= NATIVE_FAST_PATH_MIN_BYTES;
}

export function isNativeSendAdmissionSize(bytes) {
  return Number.isSafeInteger(bytes) && bytes >= NATIVE_SEND_ADMISSION_MIN_BYTES;
}

export function shouldRequestReceiveBatch({ enabled, initialTcpPreference, trickle, resume, forceRelay, totalBytes }) {
  return enabled === true && (initialTcpPreference === undefined || initialTcpPreference === true) &&
    trickle === true && resume === true && forceRelay !== true &&
    isNativeSendAdmissionSize(totalBytes);
}

export function isKnownNativeTarget({ targetCode, devices }) {
  if (typeof targetCode !== "string" || targetCode.length === 0 || !Array.isArray(devices)) return false;
  const device = devices.find(entry => entry?.code === targetCode);
  return ["ios", "android", "macos", "windows", "linux"].includes(device?.platform);
}

export function isNativeReceiveTarget({ targetCode, devices, caps }) {
  return typeof targetCode === "string" && targetCode.length > 0 &&
    (isKnownNativeTarget({ targetCode, devices }) || caps?.nativeReceiveV1 === true);
}

export function resolveInitialTcpPreference({ preference, nativeTarget }) {
  return preference === undefined ? nativeTarget === true : preference === true;
}

export function shouldPreferInitialTcp({ enabled, trickle, resume, forceRelay, totalBytes, allowMedium = false }) {
  return enabled === true && trickle === true && resume === true && forceRelay !== true &&
    isNativeFastPathSize(totalBytes) && (allowMedium === true || totalBytes >= NATIVE_TCP_COMPATIBILITY_MIN_BYTES);
}

export function isTcpIceCandidate(candidate) {
  const fields = typeof candidate === "string" ? candidate.trim().split(/\s+/) : [];
  return fields.length >= 8 && fields[0].startsWith("candidate:") &&
    fields[2].toLowerCase() === "tcp" && fields[6] === "typ";
}

export function createInitialTcpCandidates({ onLocalCandidate, onRemoteCandidate, timeoutMs = 600,
  maximumCandidates = 256, setTimer = setTimeout, clearTimer = clearTimeout }) {
  if (typeof onLocalCandidate !== "function" || typeof onRemoteCandidate !== "function" ||
      !Number.isFinite(timeoutMs) || timeoutMs <= 0 || !Number.isSafeInteger(maximumCandidates) || maximumCandidates < 1) {
    throw new TypeError("invalid initial TCP candidate limits");
  }
  const held = new Map();
  let timer = null;
  let released = false;
  let connected = false;
  let answered = false;
  const key = (candidate, local) => JSON.stringify([local, candidate.candidate, candidate.sdpMid ?? null, candidate.sdpMLineIndex ?? null]);
  const stopTimer = () => { if (timer !== null) clearTimer(timer); timer = null; };
  const withoutEndMarkers = sdp => sdp.replace(/^a=end-of-candidates(?:\r\n|\r|\n|$)/gm, "");
  const release = (additional = null) => {
    if (released) return;
    released = true;
    stopTimer();
    const pending = [...held.values(), ...(additional ? [additional] : [])];
    held.clear();
    for (const entry of pending) {
      if (entry.local) onLocalCandidate(entry.candidate);
      else onRemoteCandidate(entry.candidate);
    }
  };
  const hold = (candidate, { local }) => {
    if (!candidate?.candidate) return true;
    if (released || isTcpIceCandidate(candidate.candidate)) return false;
    if (connected) return true;
    const identity = key(candidate, local);
    if (held.has(identity)) return true;
    const entry = { candidate: { ...candidate }, local };
    if (held.size === maximumCandidates) release(entry);
    else held.set(identity, entry);
    return true;
  };
  return {
    hold,
    answerReceived() {
      if (released || connected || answered) return;
      answered = true;
      timer = setTimer(() => release(), timeoutMs);
    },
    filterSdp(sdp, { local }) {
      if (released) return withoutEndMarkers(sdp);
      const lines = [...sdp.matchAll(/[^\r\n]*(?:\r\n|\r|\n|$)/g)].map(match => match[0]).filter(Boolean);
      const mids = new Map();
      let mediaIndex = -1;
      for (const line of lines) {
        const content = line.replace(/[\r\n]+$/, "");
        if (content.startsWith("m=")) mediaIndex++;
        if (content.startsWith("a=mid:")) mids.set(mediaIndex, content.slice(6));
      }
      const removals = new Map();
      mediaIndex = -1;
      for (let index = 0; index < lines.length; index++) {
        const content = lines[index].replace(/[\r\n]+$/, "");
        if (content.startsWith("m=")) mediaIndex++;
        const candidate = content.startsWith("a=candidate:") ? content.slice(2) : content === "a=end-of-candidates" ? "" : null;
        if (candidate === null || isTcpIceCandidate(candidate)) continue;
        if (mediaIndex < 0) { release(); return withoutEndMarkers(sdp); }
        removals.set(index, { candidate, sdpMid: mids.get(mediaIndex) ?? null, sdpMLineIndex: mediaIndex });
      }
      const additional = new Set([...removals.values()].map(candidate => key(candidate, local)).filter(identity => !held.has(identity)));
      if (!connected && held.size + additional.size > maximumCandidates) { release(); return withoutEndMarkers(sdp); }
      return lines.map((line, index) => {
        const candidate = removals.get(index);
        if (!candidate) return line;
        hold(candidate, { local });
        return "";
      }).join("");
    },
    connected() {
      if (released) return;
      connected = true;
      stopTimer();
      held.clear();
    },
    release: () => release(),
    dispose() { held.clear(); released = true; stopTimer(); },
    get heldCount() { return held.size; },
    get holding() { return !released && !connected; },
  };
}
