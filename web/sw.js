// SPDX-License-Identifier: AGPL-3.0-only

// filester download worker.
//
// Turns a ReadableStream handed over from the page into a real browser
// download. The receive path in receiver.js pipes incoming WebRTC bytes into a
// stream, transfers that stream here, and navigates a hidden iframe to
// `/_filester-dl/<id>`. We answer that navigation with the stream as the
// body and `Content-Disposition: attachment`, so the bytes are written to
// the Downloads folder exactly once, progressively, with no path prompt
// and without ever staging the whole file in OPFS or RAM.
//
// Page side: sw-download.js.

const DL_RE = /^\/_filester-dl\/([^/]+)$/;

// id -> { readable, filename, size }. Filled by `filester-register`
// messages and drained by the matching fetch. Entries are short-lived: the
// download navigation fires immediately after registration. The page keeps
// that iframe until the stream closes — removing it mid-file cancels Chromium.
const pending = new Map();

self.addEventListener("install", () => self.skipWaiting());

self.addEventListener("activate", (event) => {
  // Take control of already-open tabs so the very first receive after
  // registration can stream through us instead of falling back.
  event.waitUntil(self.clients.claim());
});

self.addEventListener("message", (event) => {
  const data = event.data;
  if (!data || data.type !== "filester-register") return;
  pending.set(data.id, {
    readable: data.readable,
    filename: data.filename,
    size: data.size,
  });
  // Ack on the supplied port so the page knows the entry is filed before it
  // navigates — otherwise the fetch can outrun the registration and 404.
  const port = event.ports && event.ports[0];
  if (port) port.postMessage({ type: "filester-registered", id: data.id });
});

self.addEventListener("fetch", (event) => {
  const url = new URL(event.request.url);
  if (url.origin !== self.location.origin) return;
  const match = DL_RE.exec(url.pathname);
  if (!match) return;

  const id = decodeURIComponent(match[1]);
  const entry = pending.get(id);
  if (!entry) return; // unknown or already consumed — let it 404 normally
  pending.delete(id);

  const headers = new Headers({
    "Content-Type": "application/octet-stream",
    "Content-Disposition":
      "attachment; filename*=UTF-8''" + encodeURIComponent(entry.filename),
    "Cache-Control": "no-store",
  });
  // A known length lets the browser show real progress and finalize the
  // file cleanly. The sender's metadata is authoritative for file size.
  if (typeof entry.size === "number" && entry.size >= 0) {
    headers.set("Content-Length", String(entry.size));
  }

  event.respondWith(new Response(entry.readable, { headers }));
});
