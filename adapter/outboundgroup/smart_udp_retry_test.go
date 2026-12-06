package outboundgroup

import (
	"context"
	"net"
	"net/netip"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel/statistic"
	"github.com/stretchr/testify/require"
)

// The original association is still alive when the client reconnects.
// Opening a UDP socket succeeds even when the relay drops all return traffic.
func TestSmartUDPReconnectAfterSilentRelay(t *testing.T) {
	a, b := newSameNameUDPProxy(t, 'A'), newSameNameUDPProxy(t, 'B')
	a.lifecycleProxy, b.lifecycleProxy = newLifecycleProxy('A'), newLifecycleProxy('B')
	endpoint := a.relay
	g := newLifecycleSmart(t, a, b)
	open := func(port uint16) C.PacketConn {
		t.Helper()
		m := lifecycleDestination(port)
		m.NetWork, m.DstIP = C.UDP, netip.MustParseAddr("127.0.0.1")
		pc, err := g.ListenPacketContext(context.Background(), m)
		require.NoError(t, err)
		tr := statistic.NewUDPTracker(pc, statistic.DefaultManager, m, nil, 0, 0, false)
		t.Cleanup(func() { _ = tr.Close() })
		return tr
	}
	send := func(pc C.PacketConn, seq byte) {
		t.Helper()
		_, err := pc.WriteTo([]byte{seq}, endpoint)
		require.NoError(t, err)
	}
	reply := func(pc C.PacketConn, marker, seq byte) {
		t.Helper()
		require.NoError(t, pc.SetReadDeadline(time.Now().Add(time.Second)))
		data, put, _, err := pc.WaitReadFrom()
		if put != nil {
			defer put()
		}
		require.NoError(t, err)
		require.Equal(t, []byte{marker, seq}, data)
	}
	port := uint16(endpoint.Port)
	healthy := open(port)
	send(healthy, 1)
	reply(healthy, 'A', 1)

	sink, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer sink.Close()
	a.relay = sink.LocalAddr().(*net.UDPAddr)
	silent := open(port)
	send(silent, 2)
	require.NoError(t, sink.SetReadDeadline(time.Now().Add(time.Second)))
	var packet [1]byte
	_, _, err = sink.ReadFromUDP(packet[:])
	require.NoError(t, err)
	require.Equal(t, byte(2), packet[0])
	time.Sleep(stalledConnectionGrace + 50*time.Millisecond)

	otherPort := port ^ 1
	require.Equal(t, "A", open(otherPort).Chains()[0])
	retry := open(port)
	require.Equal(t, "B", retry.Chains()[0])
	send(retry, 3)
	reply(retry, 'B', 3)
	send(healthy, 4)
	reply(healthy, 'A', 4)
	require.Equal(t, "B", open(port).Chains()[0])
	require.NoError(t, g.Set("A"))
	require.Equal(t, "A", open(port).Chains()[0])
}

func TestSmartUDPReconnectRequiresAvailableAlternative(t *testing.T) {
	a, b, c := newSameNameUDPProxy(t, 'A'), newSameNameUDPProxy(t, 'B'), newSameNameUDPProxy(t, 'C')
	a.lifecycleProxy, b.lifecycleProxy, c.lifecycleProxy = newLifecycleProxy('A'), newLifecycleProxy('B'), newLifecycleProxy('C')
	g := newLifecycleSmart(t, a, b, c)
	m := lifecycleDestination(4000)
	m.NetWork = C.UDP
	pc, err := g.ListenPacketContext(context.Background(), m)
	require.NoError(t, err)
	defer pc.Close()
	p := g.planProxies(m, false, false)
	p.pin.UDP.Member(1).Replied()
	stale := time.Now().Add(-2 * stalledConnectionGrace)
	for _, member := range []uint32{1, 2} {
		path := p.pin.UDP.Member(member)
		path.Sent(path.Replies(), stale, true, udpFailureTTL)
	}
	require.Same(t, c, g.Unwrap(m, false))
	c.enabled.Store(false)
	require.Same(t, a, g.Unwrap(m, false), "keep the current exit when the only alternative cannot carry UDP")
}
