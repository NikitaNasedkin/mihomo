package smart

import (
	"sync"
	"sync/atomic"
	"time"
)

// UDPPaths belongs to one endpoint and membership generation in the pin LRU.
// Evidence affects only the next association and expires after an idle period.
type UDPPaths struct {
	mu       sync.Mutex
	members  map[uint32]*UDPPath
	answered atomic.Bool
}

type UDPPath struct {
	mu              sync.Mutex
	paths           *UDPPaths
	replies         atomic.Uint64
	since, lastSend time.Time
	repeated        bool
}

func (u *UDPPaths) Member(member uint32) *UDPPath {
	u.mu.Lock()
	defer u.mu.Unlock()
	if p := u.members[member]; p != nil {
		return p
	}
	if u.members == nil {
		u.members = make(map[uint32]*UDPPath)
	}
	p := &UDPPath{paths: u}
	u.members[member] = p
	return p
}

func (p *UDPPath) Replies() uint64 { return p.replies.Load() }

func (p *UDPPath) Sent(repliesBeforeWrite uint64, now time.Time, first bool, ttl time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	// A reply may be delivered before the write syscall returns, even
	// within the same clock tick. Count only sends still awaiting a reply.
	if repliesBeforeWrite != p.replies.Load() {
		return
	}
	if p.since.IsZero() || now.Sub(p.lastSend) >= ttl {
		p.since, p.repeated = now, false
	} else if first {
		p.repeated = true
	}
	if now.After(p.lastSend) {
		p.lastSend = now
	}
}

func (p *UDPPath) Replied() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.paths.answered.Store(true)
	p.replies.Add(1)
	p.since, p.repeated = time.Time{}, false
}

func (u *UDPPaths) Deferred(now time.Time, grace, ttl time.Duration) map[uint32]bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	var deferred map[uint32]bool
	for member, p := range u.members {
		p.mu.Lock()
		silent := (u.answered.Load() || p.repeated) && !p.since.IsZero() && now.Sub(p.since) >= grace && now.Sub(p.lastSend) < ttl
		p.mu.Unlock()
		if silent {
			if deferred == nil {
				deferred = make(map[uint32]bool)
			}
			deferred[member] = true
		}
	}
	return deferred
}
