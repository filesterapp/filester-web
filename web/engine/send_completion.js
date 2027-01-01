// SPDX-License-Identifier: AGPL-3.0-only

export function finishSending(dc, {
  eofMarker,
  doneMarker,
  timeoutMs,
  isAlive = () => true,
  onProgress,
}) {
  return new Promise((resolve, reject) => {
    let timeout = null;
    let poll = null;
    let settled = false;
    let awaitingAck = false;
    const finish = (error) => {
      if (settled) return;
      settled = true;
      clearTimeout(timeout);
      clearInterval(poll);
      dc.removeEventListener("message", onMessage);
      dc.removeEventListener("close", onClose);
      if (error) reject(error);
      else resolve();
    };
    const onMessage = (event) => {
      if (event.data === doneMarker) finish();
    };
    const onClose = () => finish(new Error("channel closed before receiver confirmed"));
    const startAckTimeout = () => {
      if (settled || awaitingAck) return;
      awaitingAck = true;
      clearTimeout(timeout);
      timeout = setTimeout(() => finish(new Error("no DONE ack")), timeoutMs);
    };
    const checkAlive = () => {
      if (!isAlive()) {
        finish(new Error("transfer aborted"));
        return false;
      }
      if (dc.readyState !== "open") {
        onClose();
        return false;
      }
      return true;
    };

    if (!checkAlive()) return;
    dc.addEventListener("message", onMessage);
    dc.addEventListener("close", onClose);
    timeout = setTimeout(startAckTimeout, timeoutMs);
    poll = setInterval(() => {
      if (!checkAlive()) return;
      if (dc.bufferedAmount === 0) startAckTimeout();
      if (onProgress) onProgress();
    }, 100);
    try {
      dc.send(eofMarker);
      if (dc.bufferedAmount === 0) startAckTimeout();
    } catch (error) {
      finish(error);
    }
  });
}
