// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// The broker passes small JSON messages between the two browsers of a
// transfer until they are connected to each other. It sees the offer (file
// names and sizes, network addresses), never a file.
//
// Two kinds of channel:
//   device:<code>   offers for the page that shows the code. Only the page
//                   the code was given to can listen on it.
//   session:<id>    the rest of one transfer's handshake. Its id is long and
//                   random, and only the two sides know it.

const (
	maxMessageBytes     = 256 << 10
	maxChannelsPerPage  = 64
	maxSocketsPerClient = 200
	maxRetainedBytes    = 64 << 20
	sendQueue           = 128

	// An offer waits this long for its page to be (back) online and accept.
	offerTTL = 120 * time.Second
	// Anything else only bridges a short reconnect.
	frameTTL              = 8 * time.Second
	maxRetainedCandidates = 32

	pingInterval = 30 * time.Second
	pongWait     = 75 * time.Second
	writeWait    = 10 * time.Second
)

var sessionPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{16,128}$`)

type message struct {
	Type    string `json:"type"`
	Channel string `json:"ch,omitempty"`
	Data    string `json:"data,omitempty"`
	Error   string `json:"error,omitempty"`
	Code    string `json:"code,omitempty"`
	Proof   string `json:"proof,omitempty"`
	Trickle *bool  `json:"trickle,omitempty"`
	Resume  *bool  `json:"resume,omitempty"`
}

type client struct {
	conn    *websocket.Conn
	address string
	send    chan []byte
	// Guarded by broker.mu.
	closed   bool
	channels map[string]struct{}
	proofs   map[string][32]byte // code -> hash of the token that proved it
}

type retained struct {
	payload []byte
	kind    string
	session string
	expires time.Time
}

type broker struct {
	sessions *sessions

	mu            sync.Mutex
	channels      map[string]map[*client]struct{}
	retained      map[string][]retained
	retainedBytes int
	// finished holds transfers that were answered, declined or withdrawn, so
	// that a repeated offer does not bring them back.
	finished map[string]time.Time
	sockets  map[string]int
}

func newBroker(s *sessions) *broker {
	return &broker{
		sessions: s,
		channels: map[string]map[*client]struct{}{},
		retained: map[string][]retained{},
		finished: map[string]time.Time{},
		sockets:  map[string]int{},
	}
}

// frame is what the broker reads of a published message.
type frame struct {
	body      map[string]json.RawMessage
	kind      string // offer, answer, candidate, closed or "" for the rest
	session   string
	rejected  bool
	expiresAt time.Time
}

func parseFrame(data string) (frame, bool) {
	var f frame
	if json.Unmarshal([]byte(data), &f.body) != nil || f.body == nil {
		return f, false
	}
	_ = json.Unmarshal(f.body["sessionId"], &f.session)
	_ = json.Unmarshal(f.body["rejected"], &f.rejected)
	_ = json.Unmarshal(f.body["expiresAt"], &f.expiresAt)
	var closed bool
	_ = json.Unmarshal(f.body["offerClosed"], &closed)
	switch {
	case closed:
		f.kind = "closed"
	case f.body["offer"] != nil:
		f.kind = "offer"
	case f.body["answer"] != nil:
		f.kind = "answer"
	case f.body["candidate"] != nil:
		f.kind = "candidate"
	}
	return f, sessionPattern.MatchString(f.session)
}

// subscribe returns why not, or "".
func (b *broker) subscribe(c *client, channel, proof string) string {
	now := time.Now()
	kind, name, _ := strings.Cut(channel, ":")
	var hash [32]byte
	switch {
	case kind == "device" && codePattern.MatchString(name):
		hash = sha256.Sum256([]byte(proof))
		if !b.sessions.owns(name, hash, now) {
			return "forbidden_channel"
		}
	case kind == "session" && sessionPattern.MatchString(name):
	default:
		return "forbidden_channel"
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, already := c.channels[channel]; !already && len(c.channels) >= maxChannelsPerPage {
		return "too_many_channels"
	}
	if kind == "device" {
		c.proofs[name] = hash
	}
	if b.channels[channel] == nil {
		b.channels[channel] = map[*client]struct{}{}
	}
	b.channels[channel][c] = struct{}{}
	c.channels[channel] = struct{}{}
	for _, r := range b.liveLocked(channel, now) {
		c.queueLocked(r.payload)
	}
	return ""
}

func (b *broker) unsubscribe(c *client, channel string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.leaveLocked(c, channel)
}

func (b *broker) leaveLocked(c *client, channel string) {
	delete(c.channels, channel)
	if code, ok := strings.CutPrefix(channel, "device:"); ok {
		delete(c.proofs, code)
	}
	if set := b.channels[channel]; set != nil {
		delete(set, c)
		if len(set) == 0 {
			delete(b.channels, channel)
		}
	}
}

// publish returns why not, or "".
func (b *broker) publish(c *client, channel, data string) string {
	now := time.Now()
	f, ok := parseFrame(data)
	if !ok {
		return "bad_frame"
	}
	if id, isSession := strings.CutPrefix(channel, "session:"); isSession {
		if id != f.session {
			return "forbidden_channel"
		}
		b.deliver(channel, data, f, now)
		return ""
	}
	code, isDevice := strings.CutPrefix(channel, "device:")
	if !isDevice || !codePattern.MatchString(code) || (f.kind != "offer" && f.kind != "closed") {
		return "forbidden_channel"
	}
	if !b.sessions.live(code, now) {
		return "unknown_code"
	}
	// The recipient sees the sender's code as verified only on the server's
	// word, never on the sender's.
	delete(f.body, "verifiedFrom")
	prefix, _, _ := strings.Cut(f.session, "_")
	if b.holds(c, prefix, now) {
		f.body["verifiedFrom"], _ = json.Marshal(prefix)
	}
	stamped, err := json.Marshal(f.body)
	if err != nil {
		return "bad_frame"
	}
	b.deliver(channel, string(stamped), f, now)
	return ""
}

// holds reports whether c proved code and the code is still its own.
func (b *broker) holds(c *client, code string, now time.Time) bool {
	b.mu.Lock()
	hash, ok := c.proofs[code]
	b.mu.Unlock()
	return ok && b.sessions.owns(code, hash, now)
}

func (b *broker) deliver(channel, data string, f frame, now time.Time) {
	payload, err := json.Marshal(message{Type: "message", Channel: channel, Data: data})
	if err != nil {
		return
	}
	code, isDevice := strings.CutPrefix(channel, "device:")
	b.mu.Lock()
	defer b.mu.Unlock()
	if f.kind == "closed" || f.kind == "answer" || f.rejected {
		b.finishLocked(f.session, now)
	}
	if isDevice && f.kind == "offer" {
		if until, done := b.finished[f.session]; done && now.Before(until) {
			return
		}
	}
	b.retainLocked(channel, payload, f, isDevice, now)
	for c := range b.channels[channel] {
		// A code that ran out may belong to another page by now.
		if isDevice && !b.sessions.owns(code, c.proofs[code], now) {
			continue
		}
		c.queueLocked(payload)
	}
}

// finishLocked ends a transfer's initial offer wherever it still waits.
func (b *broker) finishLocked(session string, now time.Time) {
	b.finished[session] = now.Add(offerTTL)
	for channel, items := range b.retained {
		if !strings.HasPrefix(channel, "device:") {
			continue
		}
		b.keepLocked(channel, items, func(r retained) bool { return r.session != session })
	}
}

func (b *broker) retainLocked(channel string, payload []byte, f frame, isDevice bool, now time.Time) {
	if f.kind == "" || f.kind == "closed" {
		return
	}
	items := b.liveLocked(channel, now)
	expires := now.Add(frameTTL)
	if f.kind == "offer" && isDevice {
		expires = now.Add(offerTTL)
		if !f.expiresAt.IsZero() && f.expiresAt.Before(expires) {
			expires = f.expiresAt
		}
	}
	candidates := 0
	for _, r := range items {
		if r.kind == "candidate" {
			candidates++
		}
	}
	items = b.keepLocked(channel, items, func(r retained) bool {
		if r.kind != f.kind {
			return true
		}
		if f.kind == "candidate" {
			candidates--
			return candidates < maxRetainedCandidates-1
		}
		if isDevice && r.session != f.session {
			return true
		}
		// The same offer again keeps its first deadline.
		if r.expires.Before(expires) && isDevice {
			expires = r.expires
		}
		return false
	})
	if b.retainedBytes+len(payload) > maxRetainedBytes || !now.Before(expires) {
		return
	}
	b.retainedBytes += len(payload)
	b.retained[channel] = append(items, retained{payload: payload, kind: f.kind, session: f.session, expires: expires})
}

func (b *broker) liveLocked(channel string, now time.Time) []retained {
	return b.keepLocked(channel, b.retained[channel], func(r retained) bool { return now.Before(r.expires) })
}

func (b *broker) keepLocked(channel string, items []retained, keep func(retained) bool) []retained {
	kept := make([]retained, 0, len(items))
	for _, r := range items {
		if keep(r) {
			kept = append(kept, r)
		} else {
			b.retainedBytes -= len(r.payload)
		}
	}
	if len(kept) == 0 {
		delete(b.retained, channel)
	} else {
		b.retained[channel] = kept
	}
	return kept
}

// sweep drops what ran out on channels nobody uses any more.
func (b *broker) sweep(now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for channel := range b.retained {
		b.liveLocked(channel, now)
	}
	for session, until := range b.finished {
		if !now.Before(until) {
			delete(b.finished, session)
		}
	}
}

// queueLocked never waits: a page that does not read loses the message.
func (c *client) queueLocked(payload []byte) {
	if c.closed {
		return
	}
	select {
	case c.send <- payload:
	default:
	}
}

func (b *broker) reply(c *client, m message) {
	payload, err := json.Marshal(m)
	if err != nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	c.queueLocked(payload)
}

// The default origin check stays on: only pages of this server connect.
var upgrader = websocket.Upgrader{}

func (b *broker) serve(w http.ResponseWriter, r *http.Request, address string) {
	b.mu.Lock()
	if b.sockets[address] >= maxSocketsPerClient {
		b.mu.Unlock()
		http.Error(w, "too many connections", http.StatusTooManyRequests)
		return
	}
	b.sockets[address]++
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		if b.sockets[address]--; b.sockets[address] <= 0 {
			delete(b.sockets, address)
		}
	}()

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	c := &client{
		conn: conn, address: address, send: make(chan []byte, sendQueue),
		channels: map[string]struct{}{}, proofs: map[string][32]byte{},
	}
	go c.write()
	defer func() {
		b.mu.Lock()
		for channel := range c.channels {
			b.leaveLocked(c, channel)
		}
		c.closed = true
		close(c.send)
		b.mu.Unlock()
		_ = conn.Close()
	}()

	conn.SetReadLimit(maxMessageBytes)
	_ = conn.SetReadDeadline(time.Now().Add(pongWait))
	conn.SetPongHandler(func(string) error { return conn.SetReadDeadline(time.Now().Add(pongWait)) })

	// The burst covers a whole handshake: an accepting page publishes its
	// answer and all its candidates at once.
	limit := newBucket(60, 5)
	for {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return
		}
		if !limit.allow(time.Now()) {
			b.reply(c, message{Type: "error", Error: "rate_limited"})
			continue
		}
		var m message
		if json.Unmarshal(raw, &m) != nil {
			b.reply(c, message{Type: "error", Error: "invalid_json"})
			continue
		}
		b.handle(c, m)
	}
}

func (b *broker) handle(c *client, m message) {
	refused := ""
	switch m.Type {
	case "ping":
		b.reply(c, message{Type: "pong"})
	case "subscribe":
		if refused = b.subscribe(c, m.Channel, m.Proof); refused == "" {
			b.reply(c, message{Type: "subscribed", Channel: m.Channel})
		}
	case "unsubscribe":
		b.unsubscribe(c, m.Channel)
	case "publish":
		refused = b.publish(c, m.Channel, m.Data)
	case "caps":
		// What the page behind a code can do. Every page of this package can
		// do both; a code nobody holds gets "no".
		live := b.sessions.live(m.Code, time.Now())
		b.reply(c, message{Type: "caps", Code: m.Code, Trickle: &live, Resume: &live})
	default:
		refused = "unknown_type"
	}
	if refused != "" {
		b.reply(c, message{Type: "error", Error: refused, Channel: m.Channel})
	}
}

func (c *client) write() {
	ping := time.NewTicker(pingInterval)
	defer ping.Stop()
	for {
		select {
		case payload, open := <-c.send:
			if !open {
				return
			}
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if c.conn.WriteMessage(websocket.TextMessage, payload) != nil {
				_ = c.conn.Close()
				return
			}
		case <-ping.C:
			if c.conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(writeWait)) != nil {
				_ = c.conn.Close()
				return
			}
		}
	}
}
