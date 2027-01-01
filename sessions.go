// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"math/big"
	"regexp"
	"sync"
	"time"
)

const (
	// A page renews its code when this runs out.
	codeTTL = 30 * time.Minute
	// Far below the 4.84 million possible codes, so a free one is found fast
	// and guessing one that is in use stays unlikely.
	maxLiveCodes = 200_000
)

// No I, L, O or U: they are misread.
const codeLetters = "ABCDEFGHJKMNPQRSTVWXYZ"

var codePattern = regexp.MustCompile(`^[` + codeLetters + `]{2}-[0-9]{4}$`)

var errFull = errors.New("no free code")

type codeEntry struct {
	expires   time.Time
	tokenHash [32]byte
}

// sessions holds the codes given out. In memory only: a restart ends them,
// and open pages ask for a new one.
type sessions struct {
	mu      sync.Mutex
	entries map[string]codeEntry
}

func newSessions() *sessions { return &sessions{entries: map[string]codeEntry{}} }

// issue returns a new code and the token that proves it. Only the token's
// hash is kept.
func (s *sessions) issue(now time.Time) (code, token string, expires time.Time, err error) {
	secret := make([]byte, 32)
	if _, err = rand.Read(secret); err != nil {
		return "", "", time.Time{}, err
	}
	token = base64.RawURLEncoding.EncodeToString(secret)
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.entries) >= maxLiveCodes {
		for key, entry := range s.entries {
			if !now.Before(entry.expires) {
				delete(s.entries, key)
			}
		}
		if len(s.entries) >= maxLiveCodes {
			return "", "", time.Time{}, errFull
		}
	}
	for range 50 {
		code, err = randomCode()
		if err != nil {
			return "", "", time.Time{}, err
		}
		if entry, taken := s.entries[code]; taken && now.Before(entry.expires) {
			continue
		}
		expires = now.Add(codeTTL)
		s.entries[code] = codeEntry{expires: expires, tokenHash: sha256.Sum256([]byte(token))}
		return code, token, expires, nil
	}
	return "", "", time.Time{}, errFull
}

func (s *sessions) live(code string, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[code]
	return ok && now.Before(entry.expires)
}

// owns reports whether hash is that of the token code was given out with.
func (s *sessions) owns(code string, hash [32]byte, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[code]
	return ok && now.Before(entry.expires) && subtle.ConstantTimeCompare(hash[:], entry.tokenHash[:]) == 1
}

func randomCode() (string, error) {
	pick := func(n int64) (int64, error) {
		v, err := rand.Int(rand.Reader, big.NewInt(n))
		if err != nil {
			return 0, err
		}
		return v.Int64(), nil
	}
	out := make([]byte, 0, 7)
	for range 2 {
		i, err := pick(int64(len(codeLetters)))
		if err != nil {
			return "", err
		}
		out = append(out, codeLetters[i])
	}
	out = append(out, '-')
	for range 4 {
		d, err := pick(10)
		if err != nil {
			return "", err
		}
		out = append(out, byte('0'+d))
	}
	return string(out), nil
}
