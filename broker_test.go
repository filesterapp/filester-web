// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type site struct {
	*httptest.Server
	sessions *sessions
	broker   *broker
}

func newSite(t *testing.T, c config) *site {
	t.Helper()
	s := newSessions()
	b := newBroker(s)
	h, err := newHandler(c, s, b)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(h)
	t.Cleanup(server.Close)
	return &site{server, s, b}
}

type page struct {
	t           *testing.T
	conn        *websocket.Conn
	code, token string
}

func (s *site) page(t *testing.T) *page {
	t.Helper()
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(s.URL, "http")+"/signal/ws", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	code, token, _, err := s.sessions.issue(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	return &page{t, conn, code, token}
}

// ask sends m and returns the next answer. A ping follows, so "pong" means
// that m got none.
func (p *page) ask(m message) message {
	p.t.Helper()
	for _, item := range []message{m, {Type: "ping"}} {
		if err := p.conn.WriteJSON(item); err != nil {
			p.t.Fatal(err)
		}
	}
	first := p.next()
	if first.Type != "pong" {
		for p.next().Type != "pong" {
		}
	}
	return first
}

func (p *page) next() message {
	p.t.Helper()
	_ = p.conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	var m message
	if err := p.conn.ReadJSON(&m); err != nil {
		p.t.Fatal(err)
	}
	return m
}

func (p *page) listen() {
	p.t.Helper()
	if m := p.ask(message{Type: "subscribe", Channel: "device:" + p.code, Proof: p.token}); m.Type != "subscribed" && m.Type != "message" {
		p.t.Fatalf("own code refused: %+v", m)
	}
}

func want(t *testing.T, got message, kind, reason string) {
	t.Helper()
	if got.Type != kind || got.Error != reason {
		t.Fatalf("got %+v, want type %q error %q", got, kind, reason)
	}
}

func offer(session string) string {
	return `{"offer":{"type":"offer","sdp":"x"},"sessionId":"` + session + `","files":[]}`
}

func TestOnlyTheOwnerListensOnACode(t *testing.T) {
	s := newSite(t, config{})
	owner, stranger := s.page(t), s.page(t)
	for _, proof := range []string{"", stranger.token} {
		want(t, stranger.ask(message{Type: "subscribe", Channel: "device:" + owner.code, Proof: proof}), "error", "forbidden_channel")
	}
	owner.listen()
}

func TestOfferIsStampedByTheServerOnly(t *testing.T) {
	s := newSite(t, config{})
	receiver, sender := s.page(t), s.page(t)
	receiver.listen()
	verified := func(data string) any {
		sender.ask(message{Type: "publish", Channel: "device:" + receiver.code, Data: data})
		var env map[string]any
		if err := json.Unmarshal([]byte(receiver.next().Data), &env); err != nil {
			t.Fatal(err)
		}
		return env["verifiedFrom"]
	}
	// The sender has not proved its code yet, and may not claim it.
	forged := strings.Replace(offer(sender.code+"_0123456789abcdef"), "{", `{"verifiedFrom":"`+sender.code+`",`, 1)
	if got := verified(forged); got != nil {
		t.Fatalf("forged sender passed: %v", got)
	}
	sender.listen()
	if got := verified(offer(sender.code + "_1123456789abcdef")); got != sender.code {
		t.Fatalf("verifiedFrom = %v, want %s", got, sender.code)
	}
	if got := verified(offer(receiver.code + "_2123456789abcdef")); got != nil {
		t.Fatalf("another page's code was stamped: %v", got)
	}
}

func TestOfferWaitsUntilAnsweredOrWithdrawn(t *testing.T) {
	s := newSite(t, config{})
	for _, end := range []string{
		`{"answer":{},"sessionId":"%"}`, `{"rejected":true,"sessionId":"%"}`, `{"offerClosed":true,"sessionId":"%"}`,
	} {
		receiver, sender := s.page(t), s.page(t)
		id := sender.code + "_0123456789abcdef"
		publish := func() {
			want(t, sender.ask(message{Type: "publish", Channel: "device:" + receiver.code, Data: offer(id)}), "pong", "")
		}
		subscribe := message{Type: "subscribe", Channel: "device:" + receiver.code, Proof: receiver.token}
		publish()
		want(t, receiver.ask(subscribe), "message", "")
		channel := "session:" + id
		if strings.Contains(end, "offerClosed") {
			channel = "device:" + receiver.code
		}
		sender.ask(message{Type: "publish", Channel: channel, Data: strings.Replace(end, "%", id, 1)})
		// The sender's repeat crosses the answer: it must not come back.
		publish()
		receiver.ask(message{Type: "unsubscribe", Channel: subscribe.Channel})
		receiver.ask(message{Type: "ping"})
		late := s.page(t)
		late.code, late.token = receiver.code, receiver.token
		want(t, late.ask(subscribe), "subscribed", "")
	}
}

func TestRefusals(t *testing.T) {
	s := newSite(t, config{})
	p := s.page(t)
	id := p.code + "_0123456789abcdef"
	for _, c := range []struct {
		m      message
		reason string
	}{
		{message{Type: "publish", Channel: "device:ZZ-0000", Data: offer(id)}, "unknown_code"},
		{message{Type: "publish", Channel: "device:" + p.code, Data: `{"candidate":{},"sessionId":"` + id + `"}`}, "forbidden_channel"},
		{message{Type: "publish", Channel: "session:" + id, Data: offer("another_0123456789abcdef")}, "forbidden_channel"},
		{message{Type: "publish", Channel: "session:" + id, Data: "no json"}, "bad_frame"},
		{message{Type: "subscribe", Channel: "session:short"}, "forbidden_channel"},
		{message{Type: "subscribe", Channel: "anything"}, "forbidden_channel"},
		{message{Type: "shout"}, "unknown_type"},
	} {
		want(t, p.ask(c.m), "error", c.reason)
	}
}

func TestAnExpiredCodeReachesNobody(t *testing.T) {
	s := newSite(t, config{})
	receiver, sender := s.page(t), s.page(t)
	receiver.listen()
	s.sessions.mu.Lock()
	entry := s.sessions.entries[receiver.code]
	entry.expires = time.Now().Add(-time.Second)
	s.sessions.entries[receiver.code] = entry
	s.sessions.mu.Unlock()
	want(t, sender.ask(message{Type: "publish", Channel: "device:" + receiver.code, Data: offer(sender.code + "_0123456789abcdef")}), "error", "unknown_code")
	// Given out again, its offers go to the new page only.
	s.sessions.mu.Lock()
	entry.expires, entry.tokenHash = time.Now().Add(time.Minute), [32]byte{1}
	s.sessions.entries[receiver.code] = entry
	s.sessions.mu.Unlock()
	want(t, sender.ask(message{Type: "publish", Channel: "device:" + receiver.code, Data: offer(sender.code + "_1123456789abcdef")}), "pong", "")
	want(t, receiver.ask(message{Type: "ping"}), "pong", "")
}

func TestRetainedMessagesAreBoundedAndRunOut(t *testing.T) {
	b := newBroker(newSessions())
	now := time.Now()
	channel := "session:0123456789abcdef"
	for range 3 * maxRetainedCandidates {
		f, _ := parseFrame(`{"candidate":{},"sessionId":"0123456789abcdef"}`)
		b.deliver(channel, `{}`, f, now)
	}
	if got := len(b.retained[channel]); got != maxRetainedCandidates {
		t.Fatalf("%d candidates kept, want %d", got, maxRetainedCandidates)
	}
	b.sweep(now.Add(frameTTL))
	if len(b.retained) != 0 || b.retainedBytes != 0 {
		t.Fatalf("left after the sweep: %d channels, %d bytes", len(b.retained), b.retainedBytes)
	}
}

func TestFloodIsLimited(t *testing.T) {
	s := newSite(t, config{})
	p := s.page(t)
	for range 100 {
		if err := p.conn.WriteJSON(message{Type: "ping"}); err != nil {
			t.Fatal(err)
		}
	}
	for range 100 {
		if p.next().Error == "rate_limited" {
			return
		}
	}
	t.Fatal("100 messages at once were all taken")
}

func TestOtherSitesCannotConnect(t *testing.T) {
	s := newSite(t, config{})
	header := http.Header{"Origin": {"https://elsewhere.example"}}
	if conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(s.URL, "http")+"/signal/ws", header); err == nil {
		conn.Close()
		t.Fatal("a page of another site was let in")
	}
}
