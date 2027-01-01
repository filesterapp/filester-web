# Protocol

Three layers: short JSON messages through the server until the browsers are
connected, WebRTC's own handshake inside them, and the files over a data channel.

## 1. Codes and messages through the server

`POST /signal/session` answers with a code for the page:

```json
{"code": "AB-1234", "channel": "device:AB-1234", "sessionToken": "…", "expiresAt": "…", "now": "…"}
```

A code has two letters (without I, L, O, U) and four digits, and lives for 30
minutes. The token proves that the page was given the code.
`now` is the server's time: a page whose own clock is wrong corrects the times it
reads and sends by the difference.

Everything else goes over the WebSocket `/signal/ws`:

| Direction | Message |
|---|---|
| to the server | `{"type":"subscribe","ch":…,"proof":…}`, `{"type":"unsubscribe","ch":…}` |
| to the server | `{"type":"publish","ch":…,"data":"<JSON as text>"}` |
| to the server | `{"type":"caps","code":…}`, `{"type":"ping"}` |
| from the server | `subscribed`, `message` (`ch`, `data`), `caps` (`code`, `trickle`, `resume`), `pong`, `error` (`error`, `ch`) |

There are two kinds of channel:

- `device:<code>` carries offers to the page that shows the code. Subscribing
  needs the code's token as `proof`. Only offers and their withdrawal can be
  published here. The server adds `verifiedFrom`, the sender's code, when the
  sender's socket has proved it, and removes the field when a sender wrote it.
- `session:<sessionId>` carries the rest of one transfer's handshake. The id is
  `<sender's code>_<24 hexadecimal digits>` and has to match `sessionId` in every
  message. It is the secret of the two sides: whoever knows it can take part.

The server repeats a waiting offer to a page that (re)subscribes, for at most 120
seconds and not after an answer, a refusal or a withdrawal. Other handshake
messages are repeated for 8 seconds.

Errors: `forbidden_channel`, `unknown_code`, `bad_frame`, `rate_limited`,
`too_many_channels`, `invalid_json`, `unknown_type`.

## 2. The handshake

```
sender                                                    receiver
  │── device:<code>   {offer, sessionId, files, …}           ──▶│  shows a request
  │                                                             │  the person accepts
  │◀── session:<id>   {answer, sessionId, …}                  ──│
  │◀─▶ session:<id>   {candidate, sessionId, from}            ─▶│
  │════════════ data channel "filester" open ═══════════════════│
```

The receiver creates no connection before the person accepts, so an offer alone
cannot learn its network address.

The offer carries:

| Key | Meaning |
|---|---|
| `offer` | The SDP offer |
| `files` | `[{"name": …, "size": …}]`; with `"kind": "text"` or `"link"` for a text or link |
| `expiresAt` | Until when it can be accepted, at most 120 seconds. It is published again every 2 seconds until then. |
| `trickle`, `resume`, `flowControl: 1` | What the sender can do |
| `receiveBatchBytes`, `lanes`, `laneProtocol` | Asked for; the answer confirms what the receiver does |

Other messages on the session channel:

| Message | Meaning |
|---|---|
| `{"rejected": true}` | Declined |
| `{"offer": …, "restart": true, "gen": n}` | ICE restart. With `relay: true` and `relayServers` it goes over a relay. The answer repeats `gen`, and answers to an older one are ignored. |
| `{"restartRequest": true}` | The receiver asks for such a restart |
| `{"offer": …, "resume": true, "gen": n}` | A new connection for the same transfer |
| `{"resumeAbandoned": true}` | The sender gave up reconnecting |
| `{"receiveFailed": "storage"}` | The receiving device is full |

`{"offerClosed": true}` on the device channel withdraws an offer.

A connection is first tried directly. When that fails, the sender restarts it
over the relay in `TURN_URLS` (or Cloudflare's), then over the one in
`TURNS_URLS`, if there are any.

## 3. The data channel

One ordered, reliable channel. File bytes are binary messages, at most 256 KiB
and never more than the other side's `a=max-message-size`. Control messages are
text:

| Message | From | Meaning |
|---|---|---|
| `__FILESTER_NEXT__` | sender | The next file begins |
| `__FILESTER_EOF__` | sender | That was the last file |
| `__FILESTER_DONE__` | receiver | Everything is saved |
| `__FILESTER_RESUME__{"i":…,"off":…}` | receiver | File `i` is written up to byte `off`. The first one after a connection opens says where to start; later ones report progress. |
| credit and lane messages | both | See `transfer_credit.js` and `lanes2.js` |

What keeps a transfer whole:

- **Flow control.** The receiver grants credit for what it has written, so a slow
  disk slows the sender down instead of filling memory. The sender also stops
  at 8 MiB in the browser's send buffer and goes on at 4 MiB.
- **Sizes are checked.** More or fewer bytes than announced fail the transfer.
- **DONE ends it.** An empty send buffer only means that the bytes have left.
- **Resume.** When a connection breaks, the sender builds a new one (up to three
  times) and continues at the offset the receiver reports.
- **Lanes.** On a wide-area route, a large file is spread over extra connections.
  Each piece carries its position, and the receiver puts them in order.

## Text and links

A text or a link is a transfer of one file, so the server does not see it. The
receiver shows it instead of saving it when there is exactly one entry with a
known `kind` and at most 1 MiB. A link counts only as `http:` or `https:`,
without `user:password@` and up to 8 KiB; anything else is shown as text. Nothing
opens by itself. A longer text is sent as an ordinary `.txt` file.
