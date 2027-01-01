# Filester Web

Send files from one browser to another. Open the page on both devices, enter
the code one of them shows, accept on the other: the files go straight from
browser to browser over WebRTC. No account, no upload, no size limit of its own.

This is the browser-to-browser part of [Filester](https://filester.app), with a
small server to run it yourself. It has no analytics and keeps nothing on disk.

![A computer asks to send three photos; the phone-sized window next to it shows the request with Accept and Decline](docs/images/request.png)

## What it is good for

**Photos from a phone to a computer.** Open the page on the computer and point
the phone's camera at the QR code. The phone opens the page with the code filled
in: choose the photos, press Send, and accept on the computer. Nothing to
install, no cable.

**A file too large for e-mail.** Someone wants to send you a film or a project
folder packed as one file. Press *Copy link* and send them the link in a chat.
They open it, choose the file and press Send. If the connection breaks on the
way, the transfer goes on where it stopped.

![A 700 MB film on its way, with the progress shown on both sides](docs/images/transfer.png)

**A link or a text to your other device.** Write or paste it instead of choosing
a file. It is shown on the other side with a Copy button, and nothing opens by
itself.

![A link that has arrived on the phone-sized window, with a Copy button](docs/images/link.png)

**A computer that is not yours.** In a library, a print shop or a meeting room,
get a file onto the computer without signing in to your e-mail or cloud there.
Delete the downloaded file when you are done.

**Your own server for a family, a school or an office.** Run it at an address of
your own, and the names of the files go through your server only. Between two
devices in the same network the files usually do not leave that network.

**A base for your own project.** The engine in `web/engine` is plain JavaScript
without a build step. What the licence asks of you is under [Licence](#licence).

It is the wrong tool when the other side is not there: both pages have to stay
open until the transfer is done, and nothing is stored for later. It sends to one
page at a time, and a folder has to be packed into one file first.

## Run it

With Go 1.24 or newer:

```
go run .
```

Then open <http://localhost:8080> in two browser windows. Or with Docker:

```
docker build -t filester-web .
docker run --rm -p 8080:8080 filester-web
```

Between two devices the page needs **HTTPS**: browsers turn off the features it
uses (service workers, private file storage) on plain `http://` addresses other
than localhost. Put it behind a reverse proxy that passes WebSockets on and
keeps the `Host` header. With [Caddy](https://caddyserver.com) that is:

```
files.example.com {
	reverse_proxy localhost:8080
}
```

### Settings

| Variable | Meaning | Default |
|---|---|---|
| `ADDR` | Where to listen | `:8080` |
| `TRUST_PROXY` | `1` when a reverse proxy of yours sets `X-Forwarded-For`. Without it, everyone behind the proxy shares one rate limit. Never set it without such a proxy. | off |
| `SOURCE_URL` | Where the source of the version you run is. The page links to it (see [Licence](#licence)). | not set |
| `TURN_KEY_ID`, `TURN_KEY_API_TOKEN` | A Cloudflare TURN key, for the relay below | none |
| `TURN_URLS` | Or a relay of your own: its addresses, separated by commas, such as `turn:relay.example.com:3478` | none |
| `TURNS_URLS` | Its addresses over TLS, tried last, such as `turns:relay.example.com:5349` | none |
| `TURN_SECRET` | The secret shared with your own relay | none |

### When no direct connection is possible

It works without any of this: most pairs of devices reach each other directly.
Some mobile, company and guest networks do not let them, and then the page says
that it could not connect. A TURN relay, which passes the encrypted bytes on,
solves that. There are two ways to have one.

**Cloudflare's, without a server of your own.** In the Cloudflare dashboard under
*Realtime > TURN Server*, create a TURN key, and start with its two values:

```
docker run --rm -p 8080:8080 \
  -e TURN_KEY_ID=... -e TURN_KEY_API_TOKEN=... filester-web
```

The key stays on the server; browsers get credentials that expire after 12 hours.
In January 2027 the first 1,000 GB a month were free and each further GB cost
$0.05; see [Cloudflare's prices](https://developers.cloudflare.com/realtime/sfu/platform/pricing/).
Only transfers that go through the relay count.

**Your own**, such as [coturn](https://github.com/coturn/coturn). Turn on
`use-auth-secret`, set `static-auth-secret` to your `TURN_SECRET`, and limit what
one user may use (`user-quota`, `max-bps`).

Either way every visitor of your page can get relay credentials, and what they
use is on your account. On a page open to the world, keep an eye on the usage.
What passes through a relay stays encrypted between the browsers.

## What the server sees

Files never pass through the server of this package. It does see what the
browsers need to find each other: the names and sizes of the files, and both
sides' network addresses. It writes none of that down: it is in memory for some
minutes and then gone. Two public STUN servers (Cloudflare and Google) also see
those addresses; they are in `web/engine/protocol.js`. So does a relay, if you
set one up, together with how much passes through it.

The browsers encrypt the files between each other with keys they exchange
*through this server*. So you trust whoever runs it in two ways: that it does
not swap those keys, and that it serves you the page you see here. Running it
yourself removes that question. Reading this code does not prove what another
site, filester.app included, runs at the moment you open it; its JavaScript is
served readable, so you can compare.

## How it relates to filester.app

The code in `web/engine` that moves the files is taken from the live web client
of filester.app. These parts are different:

- The page around it (`index.html`, `style.css`, `ui.js`), the relay client
  (`engine/turn.js`) and the server were written for this package.
- Some lines of the engine were changed for this package.
- Accounts, limits, analytics and everything for the Filester apps were left
  out. The apps are not part of this project, and codes of filester.app do not
  work here or the other way round.

## Code

| Path | What |
|---|---|
| `web/engine/sender.js`, `receiver.js` | The two sides of a transfer |
| `web/engine/lanes2.js`, `transfer_credit.js`, `resume.js` | Parallel connections, flow control, going on after a broken connection |
| `web/ui.js` | The page |
| `broker.go`, `sessions.go` | Introducing two browsers, and the codes |
| `docs/PROTOCOL.md` | What goes over the wire |

There is no build step: the browser runs the files as they are.

## Tests

```
go test -race ./...
cd test && npm install && npx playwright install chromium && npm test
```

The second sends real files between two Chromium windows, cuts a connection in
the middle, checks every byte received, and checks that they did not pass
through the server.

Only Chromium is tested automatically. Firefox and Safari take the same code
paths as on filester.app, but are not covered by these tests.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Report security problems as described in
[SECURITY.md](SECURITY.md).

## Licence

Copyright © 2027 Kaffe Software.

GNU Affero General Public License, version 3 only: see [LICENSE](LICENSE). In
short: use, change and share it freely, but if others use your changed version,
also over a network, you have to offer them its source under the same licence.
Set `SOURCE_URL` to where that is.

The name "Filester" and its logo are not part of the licence: see
[TRADEMARKS.md](TRADEMARKS.md). Licences of the libraries used are in
[third_party](third_party).
