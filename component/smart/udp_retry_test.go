package smart

import (
	C "github.com/metacubex/mihomo/constant"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

func TestUDPPathUnansweredAssociations(t *testing.T) {
	var u UDPPaths
	now := time.Unix(1000, 0)
	grace, ttl := 4*time.Second, 3*time.Minute
	a, b := u.Member(1), u.Member(2)
	a.Sent(a.Replies(), now, true, ttl)
	a.Sent(a.Replies(), now.Add(time.Second), false, ttl)
	require.Empty(t, u.Deferred(now.Add(grace), grace, ttl), "one unproven one-way flow")
	a.Sent(a.Replies(), now.Add(grace), true, ttl)
	require.Equal(t, map[uint32]bool{1: true}, u.Deferred(now.Add(grace), grace, ttl))
	b.Replied()
	b.Sent(0, now.Add(grace-time.Millisecond), true, ttl) // write returned after reply
	require.Equal(t, map[uint32]bool{1: true}, u.Deferred(now.Add(2*grace), grace, ttl))
	a.Replied()
	require.Empty(t, u.Deferred(now.Add(3*grace), grace, ttl))
	a.Sent(a.Replies(), now.Add(3*grace), false, ttl)
	require.Empty(t, u.Deferred(now.Add(4*grace-time.Millisecond), grace, ttl))
	require.Contains(t, u.Deferred(now.Add(4*grace), grace, ttl), uint32(1))
	require.Empty(t, u.Deferred(now.Add(3*grace+ttl), grace, ttl))
}

func TestUDPPathGenerationIsolation(t *testing.T) {
	now := time.Now()
	cache := NewPinCache(1, time.Minute)
	key := PinKey{Instance: 1, Network: C.UDP, Port: 10000}
	gen := PinGeneration{Membership: 1}
	first := cache.Begin(key, gen, 1, now)
	gen.Membership++
	next := cache.Begin(key, gen, 2, now)
	require.NotSame(t, first.UDP, next.UDP)
	first.UDP.Member(1).Replied()
	first.UDP.Member(1).Sent(1, now.Add(time.Second), true, time.Minute)
	require.Empty(t, next.UDP.Deferred(now.Add(20*time.Second), time.Second, time.Minute))
	key.Network = C.TCP
	require.Nil(t, cache.Begin(key, gen, 3, now).UDP)
}
