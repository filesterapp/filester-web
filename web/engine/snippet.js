// SPDX-License-Identifier: AGPL-3.0-only

// Text and links ("snippets"): a short text or one link sent like a file.
//
// A snippet is an ordinary one-file transfer over the data channel, so the
// server never sees what it says. Its manifest entry carries
// `kind: "text" | "link"` and a fixed name ("Text.txt" / "Link.txt"); the
// payload is the plain UTF-8 text, or the link itself. A receiver that knows
// the kind shows it in place (copy, open) instead of downloading a file; an
// older one just saves a .txt file that holds the same words.
//
// Nothing here goes into a URL, and a link is never opened by itself: the
// person taps Open. Only http(s) links without user:password@ count as links;
// anything else is shown as text. See
// docs/PROTOCOL.md, "Text and links".

/** Largest snippet shown in place; a longer text travels as a .txt file. */
export const SNIPPET_MAX_BYTES = 1024 * 1024;
/** Longest link; a longer "link" is shown as text. */
export const LINK_MAX_BYTES = 8 * 1024;
export const SNIPPET_NAMES = Object.freeze({ text: "Text.txt", link: "Link.txt" });

const encoder = new TextEncoder();

/**
 * The http(s) URL `raw` names, normalised, or null: other schemes
 * (javascript:, data:, file:, intent:, …), user:password@ (which hides the
 * real host) and anything over LINK_MAX_BYTES are not links.
 */
export function safeLinkUrl(raw) {
  if (typeof raw !== "string") return null;
  const candidate = raw.trim();
  if (!candidate || /\s/.test(candidate) || encoder.encode(candidate).length > LINK_MAX_BYTES) return null;
  let url;
  try {
    url = new URL(candidate);
  } catch (_) {
    return null;
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") return null;
  if (url.username || url.password || !url.hostname) return null;
  return url.href;
}

/**
 * What the sender typed, as a snippet: one http(s) URL and nothing else is a
 * link; any other non-blank text is text. Null when blank.
 */
export function classifySnippet(raw) {
  if (typeof raw !== "string" || !raw.trim()) return null;
  const url = safeLinkUrl(raw);
  if (url) return { kind: "link", url };
  return { kind: "text", text: raw };
}

/** The bytes a snippet sends. */
export function snippetPayload(snippet) {
  return encoder.encode(snippet.kind === "link" ? snippet.url : snippet.text);
}

/**
 * A File to hand the sender: the payload under the snippet's fixed name,
 * with `filesterKind` set for the manifest (sender.js adds it as `kind`). A
 * text too long to show in place goes as a plain .txt file (no kind).
 */
export function snippetFile(snippet) {
  const bytes = snippetPayload(snippet);
  const file = new File([bytes], SNIPPET_NAMES[snippet.kind], { type: "text/plain" });
  if (bytes.byteLength > 0 && bytes.byteLength <= SNIPPET_MAX_BYTES) {
    Object.defineProperty(file, "filesterKind", { value: snippet.kind });
  }
  return file;
}

/**
 * The snippet kind an incoming manifest asks to be shown in place, or null
 * for an ordinary transfer. Sender-controlled, so it only decides how bytes
 * are shown, never whether they are accepted: exactly one entry, a known
 * kind, and a size small enough to hold in memory.
 */
export function snippetOfferKind(files) {
  if (!Array.isArray(files) || files.length !== 1) return null;
  const [entry] = files;
  if (!entry || (entry.kind !== "text" && entry.kind !== "link")) return null;
  if (!Number.isSafeInteger(entry.size) || entry.size <= 0 || entry.size > SNIPPET_MAX_BYTES) return null;
  return entry.kind;
}

/**
 * What arrived, ready to show: a link the person may open, or text. A "link"
 * that is not a safe http(s) URL is shown as text instead.
 */
export function parseSnippet(kind, bytes) {
  const text = new TextDecoder("utf-8").decode(bytes);
  if (kind === "link") {
    const url = safeLinkUrl(text.split(/\r?\n/, 1)[0]);
    if (url) return { kind: "link", url, host: new URL(url).host };
  }
  return { kind: "text", text };
}
