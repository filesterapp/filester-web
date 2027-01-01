// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
)

func TestCloudflareCredentials(t *testing.T) {
	status, answer := http.StatusCreated, `{"iceServers":[
		{"urls":["stun:stun.cloudflare.com:3478"]},
		{"urls":["turn:turn.cloudflare.com:3478?transport=udp","turns:turn.cloudflare.com:443?transport=tcp"],"username":"u","credential":"c"}]}`
	asked := 0
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked++
		body, _ := io.ReadAll(r.Body)
		if r.Method != http.MethodPost || r.URL.Path != "/v1/turn/keys/key-id/credentials/generate-ice-servers" ||
			r.Header.Get("Authorization") != "Bearer key-token" || string(body) != `{"ttl":43200}` {
			t.Errorf("unexpected request: %s %s %q %s", r.Method, r.URL, r.Header.Get("Authorization"), body)
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, answer)
	}))
	defer api.Close()
	before := cloudflareAPI
	cloudflareAPI = api.URL
	defer func() { cloudflareAPI = before }()

	s := newSite(t, config{turnKeyID: "key-id", turnKeyToken: "key-token"})
	address := s.URL + "/signal/turn-credentials"
	if got, _, _ := get(t, address, nil); got != http.StatusUnauthorized || asked != 0 {
		t.Fatalf("without a code: %d, Cloudflare asked %d times", got, asked)
	}
	p := s.page(t)
	mine := map[string]string{"X-Session-Code": p.code, "X-Session-Token": p.token}
	got, body, _ := get(t, address, mine)
	var tiers struct{ Primary, Escalation *iceServer }
	if err := json.Unmarshal([]byte(body), &tiers); err != nil || got != http.StatusOK {
		t.Fatalf("%d %s %v", got, body, err)
	}
	want := []string{"turn:turn.cloudflare.com:3478?transport=udp", "turns:turn.cloudflare.com:443?transport=tcp"}
	if tiers.Primary == nil || !slices.Equal(tiers.Primary.URLs, want) || tiers.Primary.Username != "u" || tiers.Primary.Credential != "c" || tiers.Escalation != nil {
		t.Fatalf("unexpected tiers: %s", body)
	}
	if strings.Contains(body, "key-token") {
		t.Fatal("the key reached the page")
	}

	for name, bad := range map[string]struct {
		status int
		answer string
	}{
		"refused":  {http.StatusUnauthorized, `{}`},
		"no relay": {http.StatusCreated, `{"iceServers":[{"urls":["stun:stun.cloudflare.com:3478"]}]}`},
		"not JSON": {http.StatusCreated, `<html>`},
	} {
		status, answer = bad.status, bad.answer
		if got, body, _ := get(t, address, mine); got != http.StatusBadGateway {
			t.Errorf("%s: %d %s", name, got, body)
		}
	}
}

func TestRelaySettings(t *testing.T) {
	for name, c := range map[string]struct {
		env map[string]string
		ok  bool
	}{
		"none":             {nil, true},
		"cloudflare":       {map[string]string{"TURN_KEY_ID": "a", "TURN_KEY_API_TOKEN": "b"}, true},
		"half a key":       {map[string]string{"TURN_KEY_ID": "a"}, false},
		"own":              {map[string]string{"TURN_URLS": "turn:x", "TURN_SECRET": "s"}, true},
		"own, no secret":   {map[string]string{"TURN_URLS": "turn:x"}, false},
		"both at the same": {map[string]string{"TURN_KEY_ID": "a", "TURN_KEY_API_TOKEN": "b", "TURN_URLS": "turn:x", "TURN_SECRET": "s"}, false},
	} {
		for _, key := range []string{"TURN_KEY_ID", "TURN_KEY_API_TOKEN", "TURN_URLS", "TURNS_URLS", "TURN_SECRET"} {
			t.Setenv(key, c.env[key])
		}
		if _, err := configFromEnv(); (err == nil) != c.ok {
			t.Errorf("%s: %v", name, err)
		}
	}
}
