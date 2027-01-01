// SPDX-License-Identifier: AGPL-3.0-only

export async function createOpfsWriter(fileHandle, {
  keepExistingData = false,
  preferSyncAccess = true,
  workerFactory = () => new Worker(new URL("./opfs_writer_worker.js", import.meta.url), { type: "module" }),
  openTimeoutMs = 5000,
  operationTimeoutMs = 60_000,
} = {}) {
  const fallback = async () => {
    const writable = await fileHandle.createWritable({ keepExistingData });
    return {
      kind: "writable-stream",
      writeBatch: (chunks) => writable.write(new Blob(chunks)),
      seek: (offset) => writable.seek(offset),
      close: () => writable.close(),
      abort: () => writable.abort(),
    };
  };
  if (!preferSyncAccess) return fallback();
  let worker;
  const pending = new Map();
  let sequence = 0;
  let terminalError = null;
  let closing = null;

  const stop = (error) => {
    terminalError = terminalError || error;
    for (const request of pending.values()) {
      clearTimeout(request.timer);
      request.reject(terminalError);
    }
    pending.clear();
    if (worker) worker.terminate();
  };
  const request = (operation, payload = {}, transfer = [], timeoutMs = operationTimeoutMs) => {
    if (terminalError) return Promise.reject(terminalError);
    return new Promise((resolve, reject) => {
      const id = ++sequence;
      const timer = setTimeout(() => stop(new Error("receiver storage worker stalled")), timeoutMs);
      pending.set(id, { resolve, reject, timer });
      try {
        worker.postMessage({ id, operation, ...payload }, transfer);
      } catch (error) {
        stop(error);
      }
    });
  };

  try {
    worker = workerFactory();
    worker.onmessage = ({ data }) => {
      const active = pending.get(data.id);
      if (!active) return;
      pending.delete(data.id);
      clearTimeout(active.timer);
      if (data.error) {
        const error = new Error(data.error);
        active.reject(error);
        stop(error);
      } else {
        active.resolve(data.result);
      }
    };
    worker.onerror = () => stop(new Error("receiver storage worker failed"));
    worker.onmessageerror = () => stop(new Error("receiver storage worker message failed"));
    await request("open", { fileHandle, keepExistingData }, [], openTimeoutMs);
  } catch (error) {
    stop(error);
    return fallback();
  }

  return {
    kind: "sync-access-worker",
    writeBatch(chunks) {
      if (closing) return Promise.reject(new Error("receiver storage writer closed"));
      const buffers = [...new Set(chunks.map((chunk) => chunk.buffer))];
      return request("write", { chunks }, buffers);
    },
    seek(offset) {
      if (closing) return Promise.reject(new Error("receiver storage writer closed"));
      return request("seek", { offset });
    },
    close() {
      if (!closing) {
        closing = request("close").finally(() => stop(new Error("receiver storage writer closed")));
      }
      return closing;
    },
    abort() {
      stop(new Error("receiver storage writer aborted"));
      return Promise.resolve();
    },
  };
}
