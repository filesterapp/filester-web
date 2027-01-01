// SPDX-License-Identifier: AGPL-3.0-only

export function createReceiveWritePipeline({
  writeBatch,
  onError = () => {},
  batchBytes = 1024 * 1024,
}) {
  if (!Number.isSafeInteger(batchBytes) || batchBytes < 1 || typeof writeBatch !== "function") {
    throw new TypeError("invalid receive write pipeline configuration");
  }
  let staged = [];
  let stagedBytes = 0;
  let active = null;
  let failure = null;
  let flushing = false;
  const spaceWaiters = new Set();
  const drainWaiters = new Set();

  const settleWaiters = (waiters, error = null) => {
    const pending = [...waiters];
    waiters.clear();
    for (const waiter of pending) {
      if (error) waiter.reject(error);
      else waiter.resolve();
    }
  };

  const stop = (error, notify) => {
    if (failure) return;
    failure = error instanceof Error ? error : new Error(String(error));
    staged = [];
    stagedBytes = 0;
    settleWaiters(spaceWaiters, failure);
    settleWaiters(drainWaiters, failure);
    if (notify) {
      try { onError(failure); } catch (_) {}
    }
  };

  const startWrite = () => {
    if (active || failure || stagedBytes === 0) return;
    const chunks = staged;
    const operation = { byteLength: stagedBytes };
    staged = [];
    stagedBytes = 0;
    active = operation;
    let writing;
    try {
      writing = writeBatch(chunks, operation.byteLength);
    } catch (error) {
      active = null;
      stop(error, true);
      return;
    }
    void Promise.resolve(writing).then(
      () => {
        active = null;
        if (failure) return;
        if (flushing || stagedBytes === batchBytes || spaceWaiters.size) startWrite();
        if (failure) return;
        settleWaiters(spaceWaiters);
        if (!active && stagedBytes === 0) {
          flushing = false;
          settleWaiters(drainWaiters);
        }
      },
      (error) => {
        active = null;
        stop(error, true);
      },
    );
  };

  const waitForSpace = () => new Promise((resolve, reject) => {
    spaceWaiters.add({ resolve, reject });
  });

  const append = (bytes) => {
    if (failure) throw failure;
    if (!(bytes instanceof Uint8Array) || bytes.byteLength > batchBytes) {
      throw new RangeError("receive frame exceeds write batch capacity");
    }
    if (bytes.byteLength === 0) return null;
    if (stagedBytes + bytes.byteLength > batchBytes) {
      if (active) return waitForSpace().then(() => append(bytes));
      startWrite();
      if (failure) throw failure;
    }
    staged.push(bytes);
    stagedBytes += bytes.byteLength;
    if (stagedBytes === batchBytes) {
      if (active) return waitForSpace();
      startWrite();
      if (failure) throw failure;
    }
    return null;
  };

  return {
    append,
    flush() {
      if (failure) return Promise.reject(failure);
      flushing = true;
      startWrite();
      if (failure) return Promise.reject(failure);
      if (!active && stagedBytes === 0) {
        flushing = false;
        return Promise.resolve();
      }
      return new Promise((resolve, reject) => drainWaiters.add({ resolve, reject }));
    },
    abort(error = new Error("receive write pipeline aborted")) {
      stop(error, false);
    },
    get bufferedBytes() { return (active?.byteLength ?? 0) + stagedBytes; },
    get activeBytes() { return active?.byteLength ?? 0; },
    get stagedBytes() { return stagedBytes; },
  };
}
