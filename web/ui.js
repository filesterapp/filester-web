// SPDX-License-Identifier: AGPL-3.0-only

// The page around the transfer engine in engine/: this page's code, the
// requests that arrive for it, the send form and the list of transfers.

import { isOfferDeadlineExpired, resolveIncomingOfferDeadline } from "./engine/offer_lifecycle.js";
import { ANSWER_WAIT_MS, fmtBytes } from "./engine/protocol.js";
import { sweepReceived } from "./engine/received_store.js";
import { acceptOffer } from "./engine/receiver.js";
import { sendFiles } from "./engine/sender.js";
import { Signaling } from "./engine/signaling.js";
import { localTime, noteServerNow } from "./engine/server_clock.js";
import { classifySnippet, parseSnippet, snippetFile, snippetOfferKind } from "./engine/snippet.js";
import { setTurnSession } from "./engine/turn.js";
import { ensureDownloadWorker } from "./sw-download.js";

const $ = (id) => document.getElementById(id);
const CODE = /^[A-HJ-KM-NP-TV-Z]{2}-[0-9]{4}$/;
// The whole list of names has to fit in one message to the server.
const MAX_FILES = 1000;

function element(tag, text, props = {}) {
  const node = Object.assign(document.createElement(tag), props);
  if (text !== undefined) node.textContent = text;
  return node;
}

function button(label, onClick, className = "") {
  const node = element("button", label, { type: "button", className });
  node.addEventListener("click", onClick);
  return node;
}

function say(node, text) {
  node.textContent = text;
  node.hidden = !text;
}

/** "ab1234" and "AB 1234" are AB-1234; null when it is no code at all. */
function readCode(raw) {
  const plain = String(raw ?? "").toUpperCase().replace(/[\s-]/g, "");
  const code = `${plain.slice(0, 2)}-${plain.slice(2)}`;
  return CODE.test(code) ? code : null;
}

const describe = (files) => {
  const size = fmtBytes(files.reduce((sum, file) => sum + file.size, 0));
  const first = files[0].name.split(/[\\/]/).pop();
  return files.length === 1 ? `${first} · ${size}` : `${first} and ${files.length - 1} more · ${size}`;
};

// ─── This page's code ──────────────────────────────────────────────────

const signaling = new Signaling();
let session = null; // { code, channel, sessionToken, expiresAt }
let renewing = false;
let renewTimer = null;

function showState() {
  const online = signaling.state === "connected" && session;
  $("state").textContent = online ? "Ready. Keep this page open." : signaling.state === "disconnected" ? "Offline. Trying again…" : "Connecting…";
}

async function renewCode() {
  if (renewing) return;
  renewing = true;
  clearTimeout(renewTimer);
  try {
    const res = await fetch("/signal/session", { method: "POST" });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const next = await res.json();
    if (!CODE.test(next.code)) throw new Error("malformed answer");
    if (session) signaling.unsubscribe(session.channel);
    for (const offer of [...offers.values()]) forget(offer);
    noteServerNow(next.now);
    session = { ...next, expiresAt: localTime(next.expiresAt).getTime() };
    setTurnSession(session);
    signaling.subscribe(session.channel, session.sessionToken);
    const link = `${location.origin}/#${session.code}`;
    $("code").textContent = session.code;
    $("qr").src = `/qr?url=${encodeURIComponent(link)}`;
    $("qr").alt = `QR code of ${link}`;
    $("qr").hidden = false;
    renewTimer = setTimeout(renewCode, Math.max(10_000, session.expiresAt - Date.now()));
    say($("problem"), "");
  } catch (error) {
    console.error("no code:", error);
    say($("problem"), "Could not get a code from the server. Trying again.");
    renewTimer = setTimeout(renewCode, 10_000);
  } finally {
    renewing = false;
    showState();
  }
}

signaling.addEventListener("state", () => {
  showState();
  if (signaling.state === "connected" && !(session?.expiresAt > Date.now())) void renewCode();
});

$("renew").addEventListener("click", () => void renewCode());
$("copy").addEventListener("click", async () => {
  if (!session) return;
  try {
    await navigator.clipboard.writeText(`${location.origin}/#${session.code}`);
    $("copy").textContent = "Copied";
    setTimeout(() => { $("copy").textContent = "Copy link"; }, 1500);
  } catch (_) { /* the code is on the page */ }
});

// ─── Requests ──────────────────────────────────────────────────────────

const offers = new Map(); // sessionId -> { card, timer, id }
// Answered, declined or withdrawn: the sender repeats its offer for a while.
const settled = new Set();

function forget(offer) {
  clearTimeout(offer.timer);
  offer.card.remove();
  offers.delete(offer.id);
  settled.add(offer.id);
}

/** What another browser sent is only trusted once it has this shape. */
function isOffer(env) {
  return typeof env?.offer?.sdp === "string" && typeof env.sessionId === "string" &&
    Array.isArray(env.files) && env.files.length > 0 && env.files.length <= MAX_FILES &&
    env.files.every((file) => typeof file?.name === "string" && file.name !== "" && Number.isSafeInteger(file.size) && file.size >= 0);
}

function showOffer(env) {
  const now = Date.now();
  const expires = localTime(env.expiresAt);
  const deadline = resolveIncomingOfferDeadline(Number.isFinite(expires.getTime()) ? expires.toISOString() : null, now, ANSWER_WAIT_MS);
  if (isOfferDeadlineExpired(deadline, now)) return;
  // Only the server can say that the sender really holds this code.
  const from = CODE.test(env.verifiedFrom) ? env.verifiedFrom : "Someone";
  const kind = snippetOfferKind(env.files);
  const what = kind ? `a ${kind}` : env.files.length === 1 ? "a file" : `${env.files.length} files`;
  const card = element("li");
  const offer = { id: env.sessionId, card, timer: setTimeout(() => forget(offer), deadline - now) };
  const actions = element("p", undefined, { className: "row" });
  actions.append(
    button("Accept", () => {
      forget(offer);
      void acceptOffer({
        signaling,
        envelope: env,
        fromCode: from,
        onInbound: () => addTransfer(`From ${from}`, env.files),
      });
    }, "primary"),
    button("Decline", () => {
      forget(offer);
      signaling.publish(`session:${env.sessionId}`, JSON.stringify({ rejected: true, sessionId: env.sessionId }));
    }),
  );
  card.append(element("p", `${from} wants to send you ${what}`), element("p", kind ? fmtBytes(env.files[0].size) : describe(env.files), { className: "quiet" }), actions);
  offers.set(offer.id, offer);
  $("offers").append(card);
}

signaling.addEventListener("message", ({ detail }) => {
  if (!session || detail?.ch !== session.channel) return;
  if (detail.type === "error" && detail.error === "forbidden_channel") {
    // The server no longer knows this code: it was restarted.
    session = null;
    void renewCode();
    return;
  }
  if (detail.type !== "message") return;
  let env;
  try { env = JSON.parse(detail.data); } catch (_) { return; }
  if (env?.offerClosed === true) {
    const offer = offers.get(env.sessionId);
    if (offer) forget(offer);
    else settled.add(env.sessionId);
  } else if (isOffer(env) && !offers.has(env.sessionId) && !settled.has(env.sessionId)) {
    showOffer(env);
  }
});

// ─── Transfers ─────────────────────────────────────────────────────────

let active = 0;
addEventListener("beforeunload", (event) => { if (active > 0) event.preventDefault(); });

/** One row; the engine reports to it. */
function addTransfer(title, files) {
  const total = files.reduce((sum, file) => sum + file.size, 0);
  const row = element("li");
  const bar = element("progress", undefined, { max: 1, value: 0 });
  bar.setAttribute("aria-label", title);
  const status = element("p", "", { className: "quiet" });
  const state = { sent: 0, status: "" };
  let running = true;
  active += 1;
  row.append(element("p", `${title}: ${describe(files)}`), bar, status);
  $("transfers").prepend(row);
  $("transfers-title").hidden = false;
  return {
    update(patch) {
      Object.assign(state, patch);
      const ended = state.status === "Done" || state.status.startsWith("Failed");
      if (ended && running) {
        running = false;
        active -= 1;
      }
      bar.value = state.status === "Done" ? 1 : total > 0 ? Math.min(1, state.sent / total) : 0;
      status.textContent = ended ? state.status : `${state.status} · ${fmtBytes(state.sent)} of ${fmtBytes(total)}`;
      status.classList.toggle("problem", state.status.startsWith("Failed"));
    },
    showSnippet(kind, bytes) {
      const got = parseSnippet(kind, bytes);
      // A link is shown, never opened by itself.
      if (got.kind === "link") {
        const line = element("p");
        line.append(element("a", got.url, { href: got.url, target: "_blank", rel: "noopener noreferrer" }));
        row.append(line);
      } else {
        row.append(element("pre", got.text));
      }
      row.append(button("Copy", () => void navigator.clipboard.writeText(got.url ?? got.text).catch(() => {})));
    },
  };
}

// ─── Sending ───────────────────────────────────────────────────────────

let picked = [];

function pick(files) {
  picked = [...files];
  $("picked").textContent = picked.length ? describe(picked) : "Choose files, or drop them here";
}

$("files").addEventListener("change", () => pick($("files").files));
for (const type of ["dragover", "dragleave", "drop"]) {
  // Anywhere on the page, so that a missed drop does not open the file.
  addEventListener(type, (event) => {
    if (!event.dataTransfer?.types.includes("Files")) return;
    event.preventDefault();
    $("drop").classList.toggle("over", type === "dragover");
    if (type !== "drop") return;
    // A dropped folder has no bytes of its own and could not be read.
    const entries = [...event.dataTransfer.items].filter((item) => item.kind === "file");
    const folders = entries.some((item) => item.webkitGetAsEntry?.()?.isDirectory);
    say($("send-problem"), folders ? "Folders cannot be sent. Choose the files in them." : "");
    if (!folders && entries.length) pick(event.dataTransfer.files);
  });
}

$("send").addEventListener("submit", (event) => {
  event.preventDefault();
  const to = readCode($("to").value);
  const snippet = picked.length ? null : classifySnippet($("text").value);
  const files = picked.length ? picked : snippet ? [snippetFile(snippet)] : [];
  const problem = !to ? "Enter the code shown on the receiving page, such as AB-1234."
    : to === session?.code ? "That is the code of this page. Enter the other page's."
    : !session ? "Not connected to the server yet."
    : files.length === 0 ? "Choose a file, or write a text."
    : files.length > MAX_FILES ? `At most ${MAX_FILES} files at once.`
    : "";
  say($("send-problem"), problem);
  if (problem) return;
  void sendFiles({ signaling, ownCode: session.code, targetCode: to, files, slot: addTransfer(`To ${to}`, files) });
  $("files").value = "";
  $("text").value = "";
  pick([]);
});

// ─── Start ─────────────────────────────────────────────────────────────

// A scanned or copied link names the page to send to.
function readLink() {
  const code = readCode(location.hash.slice(1));
  if (!code) return;
  $("to").value = code;
  history.replaceState(null, "", "/");
  $("files").focus();
}
addEventListener("hashchange", readLink);
readLink();

if (typeof RTCPeerConnection !== "function" || !globalThis.isSecureContext) {
  say($("problem"), "This browser can only send and receive here over HTTPS (or on localhost), with WebRTC turned on.");
}
// Ready before the first transfer, which otherwise has to go without it.
void ensureDownloadWorker();
// What a closed tab left in this browser's storage.
setTimeout(() => {
  navigator.storage?.getDirectory?.().then((root) => sweepReceived(root)).catch(() => {});
}, 4000);
