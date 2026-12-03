package sync

import (
	"context"
	"math/rand"
	"strings"
	"sync"
	"time"
)

// backoffForAttempt returns exponential backoff duration: 1s, 2s, 4s, 8s, capped at 30s.
func backoffForAttempt(attempt int) time.Duration {
	if attempt < 0 {
		attempt = 0
	}
	d := time.Duration(1<<uint(attempt)) * time.Second
	if d > 30*time.Second {
		d = 30 * time.Second
	}
	return d
}

var (
	jitterRand   = rand.New(rand.NewSource(time.Now().UnixNano()))
	jitterRandMu sync.Mutex
)

// jitterDuration adds uniform random jitter between -delta and +delta to base duration.
func jitterDuration(base, delta time.Duration) time.Duration {
	if delta <= 0 {
		return base
	}
	jitterRandMu.Lock()
	j := jitterRand.Int63n(int64(delta)*2+1) - int64(delta)
	jitterRandMu.Unlock()
	return base + time.Duration(j)
}

// sleepWithContext pauses execution until duration elapses or context is cancelled.
func sleepWithContext(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return true
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// BuildUserKey constructs an idempotent user key: c_{credential_id}@{tag}
func BuildUserKey(credentialID, tag string) string {
	tag = strings.TrimPrefix(tag, "@")
	if tag == "" {
		return "c_" + credentialID + "@"
	}
	return "c_" + credentialID + "@" + tag
}

// compareRevision compares revisions numerically if possible, falling back to lexicographical order.
func compareRevision(a, b string) int {
	if a == b {
		return 0
	}
	aNum, aOk := parseUintSafe(a)
	bNum, bOk := parseUintSafe(b)
	if aOk && bOk {
		switch {
		case aNum < bNum:
			return -1
		case aNum > bNum:
			return 1
		default:
			return 0
		}
	}
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

func parseUintSafe(s string) (uint64, bool) {
	if s == "" {
		return 0, false
	}
	var n uint64
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + uint64(c-'0')
	}
	return n, true
}

func desiredToOp(desired string) string {
	switch desired {
	case "active":
		return "upsert"
	case "disabled", "revoked":
		return "remove"
	default:
		return "unknown"
	}
}
