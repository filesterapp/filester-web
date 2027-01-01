// SPDX-License-Identifier: AGPL-3.0-only

// Filester Web: send files from one browser to another. This server serves
// the page and introduces the two browsers to each other; the files do not
// pass through it.
package main

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"embed"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	qrcode "github.com/skip2/go-qrcode"
)

//go:embed web LICENSE
var content embed.FS

type config struct {
	address    string
	trustProxy bool
	sourceURL  string
	turnURLs   []string
	turnsURLs  []string
	turnSecret string
	// A Cloudflare Realtime TURN key, instead of a relay of one's own.
	turnKeyID    string
	turnKeyToken string
}

func list(value string) []string {
	var out []string
	for item := range strings.SplitSeq(value, ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	return out
}

func configFromEnv() (config, error) {
	c := config{
		address:    os.Getenv("ADDR"),
		trustProxy: os.Getenv("TRUST_PROXY") == "1",
		sourceURL:  os.Getenv("SOURCE_URL"),
		turnURLs:   list(os.Getenv("TURN_URLS")),
		turnsURLs:  list(os.Getenv("TURNS_URLS")),
		turnSecret: os.Getenv("TURN_SECRET"),
		// The names Cloudflare's documentation uses.
		turnKeyID:    strings.TrimSpace(os.Getenv("TURN_KEY_ID")),
		turnKeyToken: strings.TrimSpace(os.Getenv("TURN_KEY_API_TOKEN")),
	}
	if c.address == "" {
		c.address = ":8080"
	}
	if c.sourceURL != "" {
		if u, err := url.Parse(c.sourceURL); err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
			return c, errors.New("SOURCE_URL must be a web address")
		}
	}
	if (len(c.turnURLs)+len(c.turnsURLs) > 0) != (c.turnSecret != "") {
		return c, errors.New("a relay needs TURN_SECRET together with TURN_URLS or TURNS_URLS")
	}
	if (c.turnKeyID != "") != (c.turnKeyToken != "") {
		return c, errors.New("Cloudflare's relay needs both TURN_KEY_ID and TURN_KEY_API_TOKEN")
	}
	if c.turnKeyID != "" && c.turnSecret != "" {
		return c, errors.New("set either a relay of your own (TURN_SECRET) or Cloudflare's (TURN_KEY_ID), not both")
	}
	return c, nil
}

// turnTTL leaves time for a long transfer: credentials cannot be renewed
// while one is running.
const turnTTL = 12 * time.Hour

type iceServer struct {
	URLs       []string `json:"urls"`
	Username   string   `json:"username"`
	Credential string   `json:"credential"`
}

// relayCredentials follows the scheme coturn calls use-auth-secret. Without
// urls there is no such relay, and the answer says null.
func relayCredentials(urls []string, secret string, now time.Time) (*iceServer, error) {
	if len(urls) == 0 {
		return nil, nil
	}
	id := make([]byte, 8)
	if _, err := rand.Read(id); err != nil {
		return nil, err
	}
	username := fmt.Sprintf("%d:%s", now.Add(turnTTL).Unix(), hex.EncodeToString(id))
	mac := hmac.New(sha1.New, []byte(secret))
	mac.Write([]byte(username))
	return &iceServer{URLs: urls, Username: username, Credential: base64.StdEncoding.EncodeToString(mac.Sum(nil))}, nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func refuse(w http.ResponseWriter, status int, reason string) {
	writeJSON(w, status, map[string]string{"error": reason})
}

func newHandler(c config, s *sessions, b *broker) (http.Handler, error) {
	web, err := fs.Sub(content, "web")
	if err != nil {
		return nil, err
	}
	codes := newAddressLimiter(30, 0.2)
	relays := newAddressLimiter(20, 0.1)
	mux := http.NewServeMux()

	mux.HandleFunc("GET /signal/ws", func(w http.ResponseWriter, r *http.Request) {
		b.serve(w, r, clientAddress(r, c.trustProxy))
	})

	mux.HandleFunc("POST /signal/session", func(w http.ResponseWriter, r *http.Request) {
		if !codes.allow(clientAddress(r, c.trustProxy)) {
			refuse(w, http.StatusTooManyRequests, "rate_limited")
			return
		}
		code, token, expires, err := s.issue(time.Now())
		if err != nil {
			refuse(w, http.StatusServiceUnavailable, "no_free_code")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"code": code, "channel": "device:" + code, "sessionToken": token, "expiresAt": expires.UTC(), "now": time.Now().UTC(),
		})
	})

	mux.HandleFunc("GET /signal/turn-credentials", func(w http.ResponseWriter, r *http.Request) {
		hash := sha256.Sum256([]byte(r.Header.Get("X-Session-Token")))
		if !s.owns(r.Header.Get("X-Session-Code"), hash, time.Now()) {
			refuse(w, http.StatusUnauthorized, "unknown_session")
			return
		}
		if !relays.allow(clientAddress(r, c.trustProxy)) {
			refuse(w, http.StatusTooManyRequests, "rate_limited")
			return
		}
		if c.turnKeyID != "" {
			relay, err := cloudflareCredentials(r.Context(), c.turnKeyID, c.turnKeyToken)
			if err != nil {
				log.Printf("no relay credentials from Cloudflare: %v", err)
				refuse(w, http.StatusBadGateway, "relay_failed")
				return
			}
			// It lists TLS addresses too, so there is no second step.
			writeJSON(w, http.StatusOK, map[string]any{
				"primary": relay, "escalation": nil, "ttlSeconds": int(turnTTL.Seconds()),
			})
			return
		}
		now := time.Now()
		primary, err := relayCredentials(c.turnURLs, c.turnSecret, now)
		if err == nil {
			var escalation *iceServer
			if escalation, err = relayCredentials(c.turnsURLs, c.turnSecret, now); err == nil {
				writeJSON(w, http.StatusOK, map[string]any{
					"primary": primary, "escalation": escalation, "ttlSeconds": int(turnTTL.Seconds()),
				})
				return
			}
		}
		refuse(w, http.StatusInternalServerError, "relay_failed")
	})

	// The address of a code on this site as a picture, and nothing else.
	mux.HandleFunc("GET /qr", func(w http.ResponseWriter, r *http.Request) {
		target, err := url.Parse(r.URL.Query().Get("url"))
		if err != nil || (target.Scheme != "https" && target.Scheme != "http") || target.Host != r.Host ||
			target.Path != "/" || target.RawQuery != "" || !codePattern.MatchString(target.Fragment) {
			refuse(w, http.StatusBadRequest, "bad_url")
			return
		}
		png, err := qrcode.Encode(target.String(), qrcode.Medium, 384)
		if err != nil {
			refuse(w, http.StatusInternalServerError, "qr_failed")
			return
		}
		w.Header().Set("Content-Type", "image/png")
		w.Header().Set("Cache-Control", "private, max-age=300")
		_, _ = w.Write(png)
	})

	// AGPL section 13: who uses a changed version over a network must be
	// offered its source.
	mux.HandleFunc("GET /source", func(w http.ResponseWriter, r *http.Request) {
		if c.sourceURL != "" {
			http.Redirect(w, r, c.sourceURL, http.StatusFound)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		fmt.Fprintln(w, "This server runs Filester Web, licensed under the GNU AGPL version 3 (see /license).")
		fmt.Fprintln(w, "Its operator has not set SOURCE_URL yet. Ask them for the source code of this version.")
	})
	mux.HandleFunc("GET /license", func(w http.ResponseWriter, r *http.Request) {
		text, err := content.ReadFile("LICENSE")
		if err != nil {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write(text)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { fmt.Fprintln(w, "ok") })

	static := http.FileServerFS(web)
	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-cache")
		static.ServeHTTP(w, r)
	})

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; "+
			"connect-src 'self'; worker-src 'self'; frame-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		mux.ServeHTTP(w, r)
	}), nil
}

func main() {
	c, err := configFromEnv()
	if err != nil {
		log.Fatal(err)
	}
	s := newSessions()
	b := newBroker(s)
	handler, err := newHandler(c, s, b)
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		tick := time.NewTicker(30 * time.Second)
		defer tick.Stop()
		for now := range tick.C {
			b.sweep(now)
		}
	}()
	server := &http.Server{Addr: c.address, Handler: handler, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute}
	go func() {
		<-ctx.Done()
		closing, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(closing)
	}()
	log.Printf("Filester Web listens on %s", c.address)
	if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}
