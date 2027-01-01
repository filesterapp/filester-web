// SPDX-License-Identifier: AGPL-3.0-only

// A file sent without an extension (a photo shared from iOS Photos can
// arrive as "IMG_9212") would be saved by Chrome as "IMG_9212.txt". Add the
// extension its first bytes call for; names with one are left alone.
export function extensionForBytes(b) {
  if (!b || b.length < 4) return null;
  const at = (offset, sig) => {
    if (b.length < offset + sig.length) return false;
    for (let i = 0; i < sig.length; i++) {
      const want = typeof sig === "string" ? sig.charCodeAt(i) : sig[i];
      if (b[offset + i] !== want) return false;
    }
    return true;
  };
  if (at(0, [0xff, 0xd8, 0xff])) return "jpg";
  if (at(0, [0x89, 0x50, 0x4e, 0x47])) return "png";
  if (at(0, "GIF8")) return "gif";
  if (at(0, "%PDF")) return "pdf";
  if (at(0, [0x50, 0x4b, 0x03, 0x04])) return "zip";
  if (at(0, "RIFF") && at(8, "WEBP")) return "webp";
  if (at(0, "RIFF") && at(8, "WAVE")) return "wav";
  if (at(0, "ID3")) return "mp3";
  if (at(4, "ftyp") && b.length >= 12) {
    const brand = String.fromCharCode(b[8], b[9], b[10], b[11]);
    if (["heic", "heix", "hevc", "heim", "heis"].includes(brand)) return "heic";
    if (brand === "mif1" || brand === "msf1") return "heif";
    if (brand === "avif") return "avif";
    if (brand === "qt  ") return "mov";
    if (brand === "M4A ") return "m4a";
    if (brand === "M4V ") return "m4v";
    if (brand.startsWith("3gp")) return "3gp";
    return "mp4";
  }
  return null;
}

/** Whether `name` already ends in an extension ("IMG_9212.jpg" yes,
 * "IMG_9212" no). */
export function hasExtension(name) {
  return /\.[A-Za-z0-9]{1,8}$/.test(String(name || ""));
}

export function nameWithExtension(name, head) {
  const base = String(name || "");
  if (hasExtension(base)) return base;
  const ext = extensionForBytes(head);
  return ext ? `${base}.${ext}` : base;
}
