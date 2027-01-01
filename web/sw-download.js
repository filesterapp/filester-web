// SPDX-License-Identifier: AGPL-3.0-only

// sw-download.js — stream an incoming file straight to the browser's
// download manager through a same-origin Service Worker.
//
// The receiver used to stage each file in the Origin Private File System
// and then trigger an `<a download>` — which made the browser *copy* the
// staged file into Downloads. That's two disk writes and ~2× peak free
// space for big transfers, and the file only appeared once fully staged.
//
// Here the WebRTC byte stream is piped through a Service Worker that
// answers a hidden download navigation with `Content-Disposition:
// attachment`. Bytes are written to disk exactly once, progressively, and
// still land in Downloads with no path prompt. receiver.js falls back to the
// OPFS path when this isn't available (see openWriter).
//
// Worker side: sw.js.

const SW_URL = "/sw.js";
const DL_PREFIX = "/_filester-dl/";

// Safari's Service Worker → iframe download is the historically flaky
// combination; a silent failure there would hang the transfer with no
// fallback (we've already committed to the stream). Chromium and Firefox
// handle it reliably, so we keep Safari on the OPFS path. Lift this once
// it's been verified on the Safari versions you care about.
function isSafari() {
  const ua = navigator.userAgent;
  return /^((?!chrome|android|crios|fxios|edg).)*safari/i.test(ua);
}

let _transferable = null;
function transferableStreamsSupported() {
  if (_transferable !== null) return _transferable;
  try {
    const rs = new ReadableStream();
    const mc = new MessageChannel();
    // Throws synchronously (DataCloneError) when streams aren't
    // transferable — exactly the browsers where this path can't work.
    mc.port1.postMessage(rs, [rs]);
    mc.port1.close();
    mc.port2.close();
    _transferable = true;
  } catch (_) {
    _transferable = false;
  }
  return _transferable;
}

export function supportsSwDownload() {
  return (
    typeof navigator !== "undefined" &&
    "serviceWorker" in navigator &&
    typeof ReadableStream === "function" &&
    !isSafari() &&
    transferableStreamsSupported()
  );
}

let _ready = null;

// Register the worker and resolve true once it controls this page (so its
// fetch handler can answer the download navigation). Resolves false if the
// browser can't support it or the page never gets controlled — callers
// then fall back to OPFS. Safe to call repeatedly; the work runs once.
export function ensureDownloadWorker() {
  if (_ready) return _ready;
  if (!supportsSwDownload()) {
    _ready = Promise.resolve(false);
    return _ready;
  }
  _ready = (async () => {
    try {
      await navigator.serviceWorker.register(SW_URL, { scope: "/" });
      await navigator.serviceWorker.ready;
      if (navigator.serviceWorker.controller) return true;
      // Freshly installed: wait briefly for clients.claim() to take hold.
      return await new Promise((resolve) => {
        const timer = setTimeout(
          () => resolve(!!navigator.serviceWorker.controller),
          3000,
        );
        navigator.serviceWorker.addEventListener(
          "controllerchange",
          () => {
            clearTimeout(timer);
            resolve(true);
          },
          { once: true },
        );
      });
    } catch (_) {
      return false;
    }
  })();
  return _ready;
}

let _seq = 0;

function newId() {
  return (
    Date.now().toString(36) +
    "-" +
    (_seq++).toString(36) +
    "-" +
    Math.random().toString(36).slice(2, 8)
  );
}

// How long a write may sit parked with no download-manager demand before
// we fail the transfer. Matches the SCTP stall watchdog: a healthy sink
// pulls within milliseconds; a paused / cancelled / aborted download
// would otherwise hang the receive pump forever while the sender still
// looks healthy (its SCTP window keeps draining into our JS queue).
export const DOWNLOAD_STALL_MS = 20_000;

// A patient download waits as long as the person keeps it paused, and says so
// after this long.
export const DOWNLOAD_PAUSE_NOTICE_MS = 5_000;

// How long the frame of a patient download stays after the last byte: it may
// be paused right there.
const PATIENT_TEARDOWN_MS = 10 * 60_000;

// First write can wait longer: Chrome's "Save as" / uncommon-file prompt
// blocks the fetch until the user clicks through. After the first pull,
// subsequent stalls use DOWNLOAD_STALL_MS.
export const DOWNLOAD_FIRST_PULL_MS = 60_000;

// A hidden iframe navigation to an `attachment` response becomes a download
// without stealing focus or tripping popup blockers. The frame stays blank.
//
// Do NOT tear the iframe down on a timer. For a streamed Service Worker
// body the fetch is owned by this document; removing the iframe mid-file
// cancels the Response, the stream stops pulling, and the web UI freezes
// while the app keeps sending. Keep it until close()/abort().
function triggerDownload(url) {
  const iframe = document.createElement("iframe");
  iframe.hidden = true;
  iframe.src = url;
  document.body.appendChild(iframe);
  return iframe;
}

function releaseDownloadFrame(iframe) {
  if (!iframe) return;
  try { iframe.remove(); } catch (_) {}
}

// Begin a streamed download. Returns a writer:
//   write(Uint8Array) -> Promise   (awaits consumer backpressure)
//   close()           -> Promise
//   abort()           -> void
// Throws if the worker isn't controlling the page; the caller falls back.
// `patient`: a paused download is waited for; `onPause` is told when it seems
// paused (true) and when it goes on (false).
export async function startSwDownload(filename, size, { patient = false, onPause = () => {} } = {}) {
  const controlled = await ensureDownloadWorker();
  const worker = navigator.serviceWorker.controller;
  if (!controlled || !worker) throw new Error("download worker not ready");

  const id = newId();

  // The page keeps the readable's controller; the worker receives the
  // readable (transferred) and uses it as the Response body. desiredSize
  // reflects the download manager's demand across the transfer boundary,
  // which is what gives us genuine backpressure to await on.
  let controller = null;
  let cancelled = false;
  // A writer parked in awaitDemand while the consumer is saturated. At most
  // one exists at a time — the receiver's recvChain serializes write() calls.
  let demandResolve = null;
  const releaseDemand = () => {
    if (!demandResolve) return;
    const r = demandResolve;
    demandResolve = null;
    r();
  };
  const readable = new ReadableStream({
    start(c) {
      controller = c;
    },
    pull() {
      // The consumer drained below the high-water mark — wake the parked
      // writer. pull() fires again after every enqueue while demand remains,
      // so no wakeup is lost: a writer that parks after this pull already
      // fired is caught by awaitDemand's desiredSize fast path first.
      releaseDemand();
    },
    cancel() {
      // The user cancelled the browser download — stop feeding it, and wake
      // any parked writer so it observes the cancellation instead of hanging.
      cancelled = true;
      releaseDemand();
    },
  });

  // Hand the stream + an ack port to the worker, and wait for it to file
  // the entry before navigating so the fetch can't outrun registration.
  await new Promise((resolve, reject) => {
    const mc = new MessageChannel();
    const timer = setTimeout(
      () => reject(new Error("download worker register timeout")),
      5000,
    );
    mc.port1.onmessage = (e) => {
      if (e.data && e.data.type === "filester-registered" && e.data.id === id) {
        clearTimeout(timer);
        resolve();
      }
    };
    worker.postMessage(
      { type: "filester-register", id, filename, size, readable },
      [readable, mc.port2],
    );
  });

  const iframe = triggerDownload(DL_PREFIX + encodeURIComponent(id));
  let firstPull = true;

  // Backpressure: while the consumer keeps up, desiredSize stays positive
  // and we proceed immediately. When it stalls (slow disk, paused download),
  // park until the stream's pull() reports renewed demand — event-driven, so
  // a disk that recovers in 1 ms resumes in 1 ms. A stall timer bounds the
  // wait: without it a cancelled iframe fetch (or a paused download) parks
  // the receive pump forever and the sender never sees backpressure.
  let paused = false;
  const setPaused = (now) => {
    if (paused === now) return;
    paused = now;
    onPause(now);
  };
  const awaitDemand = (timeoutMs) => {
    if (cancelled) return Promise.reject(new Error("download cancelled"));
    if (controller.desiredSize === null || controller.desiredSize > 0) {
      return Promise.resolve();
    }
    return new Promise((resolve, reject) => {
      const timer = patient
        ? setTimeout(() => setPaused(true), DOWNLOAD_PAUSE_NOTICE_MS)
        : setTimeout(() => {
          demandResolve = null;
          reject(new Error("download stalled — the browser stopped writing the file"));
        }, timeoutMs);
      demandResolve = () => {
        clearTimeout(timer);
        resolve();
      };
    }).then(() => awaitDemand(timeoutMs));
  };

  const teardown = () => {
    releaseDownloadFrame(iframe);
  };

  return {
    async write(chunk) {
      const timeoutMs = firstPull ? DOWNLOAD_FIRST_PULL_MS : DOWNLOAD_STALL_MS;
      await awaitDemand(timeoutMs);
      if (cancelled) throw new Error("download cancelled");
      firstPull = false;
      setPaused(false);
      controller.enqueue(chunk);
    },
    async close() {
      try {
        controller.close();
      } finally {
        // The download manager may still be draining the last chunk; give
        // it a beat before dropping the document that owns the fetch.
        setTimeout(teardown, patient ? PATIENT_TEARDOWN_MS : 2_000);
      }
    },
    abort() {
      // Mark cancelled BEFORE erroring so a parked writer rejects cleanly
      // rather than enqueueing into an errored stream.
      cancelled = true;
      releaseDemand();
      try {
        controller.error(new Error("aborted"));
      } catch (_) {}
      teardown();
    },
  };
}
