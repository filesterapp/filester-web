// SPDX-License-Identifier: AGPL-3.0-only

// The signaling client: one WebSocket to the broker, subscriptions that
// survive a reconnect, and the two requests made over it.

const SIGNAL_URL =
  (location.protocol === "https:" ? "wss://" : "ws://") + location.host + "/signal/ws";

// Heartbeat strategy:
//   * The server sends WS-level Pings every 30s; the browser replies
//     with Pongs automatically (handled below the JS API, invisible to
//     us). If the server stops getting Pongs it closes the connection.
//   * We additionally send an app-level `{type:"ping"}` every 25s and
//     watch for `{type:"pong"}` back. If the server doesn't reply
//     within `STALE_MS` we force the WS closed so the reconnect loop
//     kicks in. Belt and suspenders: catches the case where the
//     server-side keepalive somehow drops out but the socket stays open
//     at the OS level.
//
// On `visibilitychange` (tab returns from background, phone wakes up,
// etc.) we re-verify the connection immediately rather than waiting
// for the next heartbeat tick.
const PING_INTERVAL_MS = 25_000;
const STALE_MS = 35_000;

export class Signaling extends EventTarget {
  constructor() {
    super();
    this.ws = null;
    this.subs = new Set();
    this.attempt = 0;
    this.state = "disconnected";
    this._keepaliveTimer = null;
    this._lastSeenAt = 0;
    this._setState("connecting");
    this._connect();

    // Re-check on tab return. Browsers throttle background timers, so
    // a phone that's been asleep for an hour may have a "stuck"
    // looking-connected WS until the heartbeat happens to fire.
    if (typeof document !== "undefined") {
      document.addEventListener("visibilitychange", () => {
        if (document.visibilityState === "visible") this._verifyAlive();
      });
    }
  }

  _setState(s) {
    this.state = s;
    this.dispatchEvent(new CustomEvent("state", { detail: s }));
  }

  _connect() {
    this._stopKeepalive();
    this._setState("connecting");
    this.ws = new WebSocket(SIGNAL_URL);
    this.ws.onopen = () => {
      this.attempt = 0;
      this._lastSeenAt = Date.now();
      this._setState("connected");
      // Reinstall any prior subscriptions on reconnect, with their proof.
      for (const ch of this.subs) {
        this.ws.send(JSON.stringify(this._subscribeFrame(ch)));
      }
      this._startKeepalive();
    };
    this.ws.onmessage = (ev) => {
      this._lastSeenAt = Date.now();
      try {
        const m = JSON.parse(ev.data);
        // Swallow our own keepalive responses — no consumer needs to
        // see them, and dispatching would generate noise on the bus.
        if (m && m.type === "pong") return;
        this.dispatchEvent(new CustomEvent("message", { detail: m }));
      } catch (_) {}
    };
    this.ws.onclose = () => {
      this._stopKeepalive();
      this._setState("disconnected");
      const delay = Math.min(500 * (1 << this.attempt), 15000);
      this.attempt = Math.min(this.attempt + 1, 6);
      setTimeout(() => this._connect(), delay);
    };
    this.ws.onerror = () => this.ws.close();
  }

  _startKeepalive() {
    this._stopKeepalive();
    this._keepaliveTimer = setInterval(() => this._heartbeat(), PING_INTERVAL_MS);
  }

  _stopKeepalive() {
    if (this._keepaliveTimer) {
      clearInterval(this._keepaliveTimer);
      this._keepaliveTimer = null;
    }
  }

  _heartbeat() {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) return;
    // If we haven't heard anything from the server in too long, the
    // socket is effectively dead. Force-close to trigger reconnect.
    if (Date.now() - this._lastSeenAt > STALE_MS) {
      try { this.ws.close(); } catch (_) {}
      return;
    }
    try {
      this.ws.send(JSON.stringify({ type: "ping" }));
    } catch (_) {
      // Send threw: the connection is gone. Close to trigger reconnect.
      try { this.ws.close(); } catch (_) {}
    }
  }

  /// Called when the tab returns from background. We may have been
  /// asleep long enough that the connection is dead but the browser
  /// hasn't surfaced `onclose` yet.
  _verifyAlive() {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) {
      this._connect();
      return;
    }
    if (Date.now() - this._lastSeenAt > STALE_MS) {
      try { this.ws.close(); } catch (_) {}
      return;
    }
    // Send a ping so we get a pong back and refresh `_lastSeenAt`.
    this._heartbeat();
  }

  /// [proof] is the code's sessionToken: the broker lets only the tab that
  /// was given the code listen on it.
  subscribe(ch, proof = null) {
    this.subs.add(ch);
    if (!this.proofs) this.proofs = new Map();
    if (proof) this.proofs.set(ch, proof);
    else this.proofs.delete(ch);
    if (this.state === "connected") {
      this.ws.send(JSON.stringify(this._subscribeFrame(ch)));
    }
  }
  _subscribeFrame(ch) {
    const proof = this.proofs && this.proofs.get(ch);
    return proof ? { type: "subscribe", ch, proof } : { type: "subscribe", ch };
  }
  unsubscribe(ch) {
    this.subs.delete(ch);
    if (this.proofs) this.proofs.delete(ch);
    if (this.state === "connected") {
      this.ws.send(JSON.stringify({ type: "unsubscribe", ch }));
    }
  }
  publish(ch, data) {
    if (this.state !== "connected") return false;
    this.ws.send(JSON.stringify({ type: "publish", ch, data }));
    return true;
  }

  /// Resolve a recipient `code` to trickle + resume capability over this
  /// warm socket. Legacy-safe: a closed socket, timeout, or error
  /// resolves to `{trickle:false, resume:false}` (complete offer, no RESUME wait).
  probeCaps(code, timeoutMs = 1500) {
    return new Promise((resolve) => {
      const none = { trickle: false, resume: false };
      if (this.state !== "connected" || !this.ws) {
        resolve(none);
        return;
      }
      let settled = false;
      const finish = (val) => {
        if (settled) return;
        settled = true;
        this.removeEventListener("message", onMsg);
        clearTimeout(timer);
        resolve(val);
      };
      const onMsg = (ev) => {
        const m = ev.detail;
        if (m && m.type === "caps" && m.code === code) {
          finish({
            trickle: m.trickle === true,
            resume: m.resume === true,
          });
        }
      };
      this.addEventListener("message", onMsg);
      const timer = setTimeout(() => finish(none), timeoutMs);
      try {
        this.ws.send(JSON.stringify({ type: "caps", code }));
      } catch (_) {
        finish(none);
      }
    });
  }

}
