// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// cloudflareAPI is a variable for the tests.
var cloudflareAPI = "https://rtc.live.cloudflare.com"

// The page waits four seconds for its answer.
var cloudflareClient = &http.Client{Timeout: 3 * time.Second}

// cloudflareCredentials asks Cloudflare Realtime for relay credentials for
// one page. The key stays here; the page gets only what expires.
// https://developers.cloudflare.com/realtime/turn/generate-credentials/
func cloudflareCredentials(ctx context.Context, keyID, token string) (*iceServer, error) {
	body, err := json.Marshal(map[string]int{"ttl": int(turnTTL.Seconds())})
	if err != nil {
		return nil, err
	}
	address := cloudflareAPI + "/v1/turn/keys/" + url.PathEscape(keyID) + "/credentials/generate-ice-servers"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, address, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	res, err := cloudflareClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusCreated && res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d", res.StatusCode)
	}
	var answer struct {
		IceServers []iceServer `json:"iceServers"`
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, 64<<10)).Decode(&answer); err != nil {
		return nil, err
	}
	// The other entry lists STUN servers, which the page has already.
	for _, server := range answer.IceServers {
		if server.Username == "" || server.Credential == "" {
			continue
		}
		var urls []string
		for _, u := range server.URLs {
			if strings.HasPrefix(u, "turn:") || strings.HasPrefix(u, "turns:") {
				urls = append(urls, u)
			}
		}
		if len(urls) > 0 {
			server.URLs = urls
			return &server, nil
		}
	}
	return nil, errors.New("no relay in the answer")
}
