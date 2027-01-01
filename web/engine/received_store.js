// SPDX-License-Identifier: AGPL-3.0-only

// A file received through the browser's own storage (OPFS) is there twice
// once it has been saved: in Downloads, and as the copy it was saved from.
//
// The copy goes a while after the save, and whatever a closed tab left
// behind goes the next time the page opens or receives something.

const OURS = /^filester-(?:dl|resume)-/;

/** Older than this, a file belongs to no transfer that can still go on. */
export const LEFTOVER_AGE_MS = 60 * 60_000;

/**
 * How long the copy stays after the save was handed to the browser. It says
 * nothing when it is done, so: five minutes (it may ask where to save), and
 * the time a slow disk needs, 20 MB a second.
 */
export const dropDelayMs = (size) => 5 * 60_000 + Math.ceil((Number(size) || 0) / 20e6) * 1000;

/** Removes the copy later. Failing is fine: the next sweep finds it. */
export function dropLater(root, name, delayMs, setTimer = setTimeout) {
  return setTimer(() => {
    Promise.resolve(root.removeEntry(name)).catch(() => {});
  }, delayMs);
}

/**
 * Removes our files that nothing has written to for [LEFTOVER_AGE_MS]. A file
 * another tab is writing right now is locked, so removing it fails and it
 * stays. Returns how many went.
 */
export async function sweepReceived(root, { now = Date.now(), keep = () => false } = {}) {
  let removed = 0;
  try {
    const names = [];
    for await (const [name, handle] of root.entries()) {
      if (OURS.test(name) && !keep(name)) names.push([name, handle]);
    }
    for (const [name, handle] of names) {
      try {
        const file = await handle.getFile();
        if (now - file.lastModified < LEFTOVER_AGE_MS) continue;
        await root.removeEntry(name);
        removed += 1;
      } catch (_) {}
    }
  } catch (_) {}
  return removed;
}
