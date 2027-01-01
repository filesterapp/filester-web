// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

// bucket is a token bucket: burst at once, then perSecond.
type bucket struct {
	tokens, burst, perSecond float64
	updated                  time.Time
}

func newBucket(burst, perSecond float64) *bucket {
	return &bucket{tokens: burst, burst: burst, perSecond: perSecond, updated: time.Now()}
}

func (b *bucket) allow(now time.Time) bool {
	b.tokens = min(b.burst, b.tokens+now.Sub(b.updated).Seconds()*b.perSecond)
	b.updated = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// addressLimiter keeps one bucket per client address.
type addressLimiter struct {
	mu               sync.Mutex
	burst, perSecond float64
	buckets          map[string]*bucket
	swept            time.Time
}

func newAddressLimiter(burst, perSecond float64) *addressLimiter {
	return &addressLimiter{burst: burst, perSecond: perSecond, buckets: map[string]*bucket{}, swept: time.Now()}
}

func (l *addressLimiter) allow(address string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	if now.Sub(l.swept) > time.Minute {
		l.swept = now
		for key, b := range l.buckets {
			// Full again: the same as a new one.
			if b.tokens+now.Sub(b.updated).Seconds()*b.perSecond >= b.burst {
				delete(l.buckets, key)
			}
		}
	}
	b := l.buckets[address]
	if b == nil {
		b = newBucket(l.burst, l.perSecond)
		l.buckets[address] = b
	}
	return b.allow(now)
}

// clientAddress is who is asking. X-Forwarded-For counts only when the
// operator says a proxy of theirs sets it, and then only its last entry: the
// ones before it are whatever the client wrote. An IPv6 client usually has a
// whole /64, so that is what is counted.
func clientAddress(r *http.Request, trustProxy bool) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	if trustProxy {
		if values := r.Header.Values("X-Forwarded-For"); len(values) > 0 {
			parts := strings.Split(values[len(values)-1], ",")
			host = strings.TrimSpace(parts[len(parts)-1])
		}
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return host
	}
	if ip.To4() == nil {
		return ip.Mask(net.CIDRMask(64, 128)).String()
	}
	return ip.String()
}
