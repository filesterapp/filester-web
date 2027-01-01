// SPDX-License-Identifier: AGPL-3.0-only

export function createOpfsWorkerHandler(reply, { coalesce = true } = {}) {
  let handle = null;
  let offset = 0;
  let scratch = null;
  let operations = Promise.resolve();

  const execute = async ({ id, operation, ...payload }) => {
    try {
      if (operation === "open") {
        if (handle) throw new Error("receiver storage writer already open");
        handle = await payload.fileHandle.createSyncAccessHandle();
        if (!payload.keepExistingData) await handle.truncate(0);
        offset = 0;
      } else if (!handle) {
        throw new Error("receiver storage writer closed");
      } else if (operation === "write") {
        let chunks = payload.chunks;
        if (coalesce && chunks.length >= 8) {
          const byteLength = chunks.reduce((total, chunk) => total + chunk.byteLength, 0);
          if (byteLength > 0 && byteLength <= 1024 * 1024) {
            scratch ||= new Uint8Array(1024 * 1024);
            let position = 0;
            for (const chunk of chunks) {
              scratch.set(chunk, position);
              position += chunk.byteLength;
            }
            chunks = [scratch.subarray(0, byteLength)];
          }
        }
        for (const chunk of chunks) {
          let written = 0;
          while (written < chunk.byteLength) {
            const count = handle.write(chunk.subarray(written), { at: offset });
            if (!Number.isInteger(count) || count <= 0 || count > chunk.byteLength - written) {
              throw new Error("receiver storage write made no progress");
            }
            written += count;
            offset += count;
          }
        }
      } else if (operation === "seek") {
        if (!Number.isSafeInteger(payload.offset) || payload.offset < 0) {
          throw new Error("invalid receiver storage offset");
        }
        offset = payload.offset;
      } else if (operation === "close") {
        await handle.flush();
        await handle.close();
        handle = null;
        scratch = null;
      } else {
        throw new Error("unknown receiver storage operation");
      }
      reply({ id, result: offset });
    } catch (error) {
      if (handle) {
        try { await handle.close(); } catch (_) {}
        handle = null;
      }
      scratch = null;
      reply({ id, error: error && error.message ? error.message : String(error) });
    }
  };

  return ({ data }) => {
    operations = operations.then(() => execute(data));
    return operations;
  };
}

if (typeof self !== "undefined" && typeof document === "undefined") {
  self.onmessage = createOpfsWorkerHandler((message) => self.postMessage(message));
}
