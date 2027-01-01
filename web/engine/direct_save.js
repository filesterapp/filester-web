// SPDX-License-Identifier: AGPL-3.0-only

// Which files go straight to Downloads instead of through the browser's own
// storage (OPFS). There a file is kept twice until it is saved, so a 20 GB
// video needs 40 GB free. Straight to Downloads (sw-download.js) it is written
// once, but the browser's download list then rules over the transfer: whoever
// cancels it there ends it. So only where the copy hurts: large transfers,
// and those that fill the storage on the way (a private window has less than
// 1 GB). The browser is not asked beforehand: Chrome always claims 10 GB.
//
// Tried in Chrome only. Firefox stops a quiet Service Worker after 30 s, and
// Safari and phones were never tried on real devices: all keep the copy.

import { hasChromiumBrand } from "./send_burst_limit.js";

/** All files of a transfer together, from here on. */
export const DIRECT_MIN_BYTES = 5e9;

/** What the page says when the browser ends the download: a click on Cancel or a full disk, it does not tell which. */
export const DOWNLOAD_STOPPED = "your browser stopped the download — check the free space and try again";

export const DOWNLOAD_PAUSED = "Paused in your browser’s downloads";

/**
 * A sender gives a silent receiver up after 60 s. While the download is
 * paused, the batch that waits (it is here, in memory) is acknowledged in
 * small steps, one every 40 s: enough for a pause of about 20 minutes.
 */
export const PAUSE_STEP_MS = 40_000;
export const PAUSE_STEPS = 32;

/** A computer's Chrome, Edge or another Chromium, on the website itself. */
export function canSaveDirectly({ nav = navigator, protocol = location.protocol } = {}) {
  return /^https?:$/.test(protocol) &&
    hasChromiumBrand(nav.userAgentData) && nav.userAgentData.mobile === false;
}

/** Whether a transfer of [total] bytes is saved without a copy from the start. */
export const savesDirectly = (total, options) => total >= DIRECT_MIN_BYTES && canSaveDirectly(options);
