// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
)

func get(t *testing.T, address string, headers map[string]string) (int, string, http.Header) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, address, nil)
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	client := http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	return res.StatusCode, string(body), res.Header
}

func TestCodes(t *testing.T) {
	s := newSessions()
	now := time.Now()
	seen := map[string]bool{}
	for range 2000 {
		code, token, _, err := s.issue(now)
		if err != nil || !codePattern.MatchString(code) || seen[code] || len(token) != 43 {
			t.Fatalf("bad code %q (seen %v), token length %d, %v", code, seen[code], len(token), err)
		}
		seen[code] = true
		if !s.live(code, now) || s.live(code, now.Add(codeTTL)) {
			t.Fatalf("%s does not live for exactly %v", code, codeTTL)
		}
	}
}

func TestRelayCredentials(t *testing.T) {
	// The known answer for coturn's use-auth-secret scheme is base64(HMAC-SHA1).
	s := newSite(t, config{turnURLs: []string{"turn:relay.example:3478"}, turnSecret: "secret"})
	address := s.URL + "/signal/turn-credentials"
	if status, _, _ := get(t, address, nil); status != http.StatusUnauthorized {
		t.Fatalf("without a code: %d", status)
	}
	p := s.page(t)
	status, body, _ := get(t, address, map[string]string{"X-Session-Code": p.code, "X-Session-Token": p.token})
	var got struct{ Primary, Escalation *iceServer }
	if err := json.Unmarshal([]byte(body), &got); err != nil || status != http.StatusOK {
		t.Fatalf("%d %s %v", status, body, err)
	}
	if got.Primary == nil || len(got.Primary.Credential) != 28 || !strings.Contains(got.Primary.Username, ":") || got.Escalation != nil {
		t.Fatalf("unexpected credentials: %s", body)
	}
}

func TestQRIsForThisSiteOnly(t *testing.T) {
	s := newSite(t, config{})
	for target, want := range map[string]int{
		s.URL + "/#AB-1234":                  http.StatusOK,
		"https://elsewhere.example/#AB-1234": http.StatusBadRequest,
		s.URL + "/#hello":                    http.StatusBadRequest,
		s.URL + "/other#AB-1234":             http.StatusBadRequest,
	} {
		if status, _, _ := get(t, s.URL+"/qr?url="+url.QueryEscape(target), nil); status != want {
			t.Errorf("%s: %d, want %d", target, status, want)
		}
	}
}

func TestSourceOffer(t *testing.T) {
	if status, body, _ := get(t, newSite(t, config{}).URL+"/source", nil); status != http.StatusOK || !strings.Contains(body, "AGPL") {
		t.Fatalf("%d %s", status, body)
	}
	status, _, header := get(t, newSite(t, config{sourceURL: "https://code.example/fork"}).URL+"/source", nil)
	if status != http.StatusFound || header.Get("Location") != "https://code.example/fork" {
		t.Fatalf("%d %v", status, header)
	}
}

func TestPages(t *testing.T) {
	s := newSite(t, config{})
	for path, text := range map[string]string{"/": "Filester Web", "/engine/sender.js": "sendFiles", "/license": "AFFERO"} {
		status, body, header := get(t, s.URL+path, nil)
		if status != http.StatusOK || !strings.Contains(body, text) || !strings.Contains(header.Get("Content-Security-Policy"), "default-src 'none'") {
			t.Errorf("%s: %d, %v", path, status, header)
		}
	}
}

func TestClientAddress(t *testing.T) {
	r := &http.Request{RemoteAddr: "10.0.0.1:5", Header: http.Header{"X-Forwarded-For": {"1.1.1.1, 2.2.2.2"}}}
	if got := clientAddress(r, false); got != "10.0.0.1" {
		t.Errorf("without a trusted proxy: %s", got)
	}
	if got := clientAddress(r, true); got != "2.2.2.2" {
		t.Errorf("behind a proxy: %s", got)
	}
	r = &http.Request{RemoteAddr: "[2001:db8:1:2:3::4]:5"}
	if got := clientAddress(r, false); got != "2001:db8:1:2::" {
		t.Errorf("IPv6: %s", got)
	}
}
