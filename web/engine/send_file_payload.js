// SPDX-License-Identifier: AGPL-3.0-only

export async function sendFilePayload(file, {
  channel,
  offset = 0,
  readBatchSize = 1024 * 1024,
  getChunkSize,
  bufferedHigh,
  waitForDrain,
  isAlive = () => true,
  onSent,
  credit = null,
}) {
  if (!Number.isSafeInteger(file.size) || file.size < 0 ||
      !Number.isSafeInteger(offset) || offset < 0 || offset > file.size) {
    throw new RangeError("invalid file offset");
  }
  if (!Number.isSafeInteger(readBatchSize) || readBatchSize <= 0 ||
      !Number.isSafeInteger(bufferedHigh) || bufferedHigh <= 0) {
    throw new RangeError("invalid send buffer size");
  }

  const checkAlive = () => {
    if (!isAlive()) throw new Error("transfer aborted");
    if (channel.readyState !== "open") {
      throw new Error("channel closed mid-transfer");
    }
  };
  const frameSize = (remaining) => {
    const chunkSize = getChunkSize();
    if (!Number.isSafeInteger(chunkSize) || chunkSize <= 0) {
      throw new RangeError("invalid negotiated chunk size");
    }
    return Math.min(chunkSize, bufferedHigh, remaining);
  };
  const fetchBatch = (readOffset) => {
    if (readOffset >= file.size) return null;
    const pending = file.slice(
      readOffset,
      Math.min(readOffset + readBatchSize, file.size),
    ).arrayBuffer();
    pending.catch(() => {});
    return pending;
  };

  checkAlive();
  let nextBatch = fetchBatch(offset);
  let queuedBytes = 0;
  for (let readOffset = offset; readOffset < file.size;) {
    const batch = await nextBatch;
    checkAlive();
    const expectedBytes = Math.min(readBatchSize, file.size - readOffset);
    if (batch.byteLength !== expectedBytes) {
      throw new Error("file read returned an unexpected byte count");
    }
    readOffset += batch.byteLength;
    nextBatch = fetchBatch(readOffset);

    for (let batchOffset = 0; batchOffset < batch.byteLength;) {
      checkAlive();
      let length = frameSize(batch.byteLength - batchOffset);
      while (true) {
        if (channel.bufferedAmount + length > bufferedHigh) {
          await waitForDrain();
        } else if (credit && !credit.tryReserve(length)) {
          await credit.waitForCredit(length);
        } else {
          break;
        }
        checkAlive();
        length = frameSize(batch.byteLength - batchOffset);
      }
      channel.send(new Uint8Array(batch, batchOffset, length));
      batchOffset += length;
      queuedBytes += length;
      if (onSent) onSent(length);
    }
  }
  return queuedBytes;
}
