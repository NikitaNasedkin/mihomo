package tunnel

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/stretchr/testify/require"
)

type udpLifecyclePacket struct {
	C.PacketAdapter
	metadata *C.Metadata
	key      string
	reply    chan struct{}
	dropped  atomic.Int32
}

var udpLifecycleTestID atomic.Uint64

func (p *udpLifecyclePacket) Metadata() *C.Metadata { return p.metadata }
func (p *udpLifecyclePacket) Data() []byte          { return []byte{1} }
func (p *udpLifecyclePacket) Drop()                 { p.dropped.Add(1) }
func (p *udpLifecyclePacket) Key() string           { return p.key }
func (p *udpLifecyclePacket) WriteBack(data []byte, _ net.Addr) (int, error) {
	select {
	case p.reply <- struct{}{}:
	default:
	}
	return len(data), nil
}

type udpLifecycleConn struct {
	C.PacketConn
	errors []error
	closed chan struct{}
	reply  chan net.Addr
	writes atomic.Int32
	once   sync.Once
}

func (pc *udpLifecycleConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	i := int(pc.writes.Add(1)) - 1
	if i < len(pc.errors) && pc.errors[i] != nil {
		return 0, pc.errors[i]
	}
	select {
	case pc.reply <- addr:
	default:
	}
	return len(p), nil
}

func (pc *udpLifecycleConn) SetReadDeadline(time.Time) error { return nil }
func (pc *udpLifecycleConn) RemoteDestination() string       { return "loopback-fixture" }
func (pc *udpLifecycleConn) Chains() C.Chain                 { return C.Chain{"udp-lifecycle"} }
func (pc *udpLifecycleConn) ProviderChains() C.Chain         { return nil }
func (pc *udpLifecycleConn) WaitReadFrom() ([]byte, func(), net.Addr, error) {
	select {
	case addr := <-pc.reply:
		return []byte{1}, nil, addr, nil
	case <-pc.closed:
		return nil, nil, nil, net.ErrClosed
	}
}
func (pc *udpLifecycleConn) Close() error {
	pc.once.Do(func() { close(pc.closed) })
	return nil
}

func TestUDPWriteClosesOnlyBrokenTransport(t *testing.T) {
	sender := newPacketSender()
	pc := &udpLifecycleConn{errors: []error{fmt.Errorf("relay: %w", io.ErrClosedPipe)}, closed: make(chan struct{})}
	packet := &udpLifecyclePacket{metadata: &C.Metadata{NetWork: C.UDP, DstIP: netip.MustParseAddr("127.0.0.1"), DstPort: 8900}}
	sender.AddMapping(packet.metadata, packet.metadata)
	sender.Send(packet)
	done := make(chan struct{})
	go func() {
		defer close(done)
		sender.Process(pc, nil)
	}()
	defer func() {
		sender.Close()
		<-done
	}()
	select {
	case <-pc.closed:
	case <-time.After(time.Second):
		t.Fatal("dead relay left its reader and NAT entry waiting")
	}
	require.EqualValues(t, 1, packet.dropped.Load())
}

func TestUDPWriteDoesNotCloseOnDatagramError(t *testing.T) {
	sender := newPacketSender()
	bad := fmt.Errorf("datagram too large")
	pc := &udpLifecycleConn{errors: []error{bad}, closed: make(chan struct{})}
	first := &udpLifecyclePacket{metadata: &C.Metadata{NetWork: C.UDP, DstIP: netip.MustParseAddr("127.0.0.1"), DstPort: 8900}}
	next := &udpLifecyclePacket{metadata: &C.Metadata{NetWork: C.UDP, DstIP: netip.MustParseAddr("127.0.0.1"), DstPort: 8901}}
	for _, packet := range []*udpLifecyclePacket{first, next} {
		sender.AddMapping(packet.metadata, packet.metadata)
		sender.Send(packet)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		sender.Process(pc, nil)
	}()
	defer func() {
		sender.Close()
		<-done
	}()
	require.Eventually(t, func() bool { return next.dropped.Load() == 1 }, time.Second, time.Millisecond)
	require.EqualValues(t, 2, pc.writes.Load())
	select {
	case <-pc.closed:
		t.Fatal("a datagram error closed a shared UDP transport")
	default:
	}
}

func TestUDPSenderCloseReleasesEveryPacket(t *testing.T) {
	for i := 0; i < 100; i++ {
		sender := newPacketSender()
		packets := make([]udpLifecyclePacket, 4)
		var workers sync.WaitGroup
		start := make(chan struct{})
		for i := range packets {
			workers.Add(1)
			go func(p *udpLifecyclePacket) {
				defer workers.Done()
				<-start
				sender.Send(p)
			}(&packets[i])
		}
		close(start)
		sender.Close()
		workers.Wait()
		for i := range packets {
			require.EqualValues(t, 1, packets[i].dropped.Load())
		}
	}
}

type udpLifecycleProxy struct {
	C.Proxy
	sockets chan C.PacketConn
}

func (p *udpLifecycleProxy) ListenPacketContext(context.Context, *C.Metadata) (C.PacketConn, error) {
	return <-p.sockets, nil
}

func TestUDPSameSourceCanReopenAfterTransportCloses(t *testing.T) {
	key := fmt.Sprintf("%s-%d", t.Name(), udpLifecycleTestID.Add(1))
	proxy := &udpLifecycleProxy{sockets: make(chan C.PacketConn, 2)}
	dead := &udpLifecycleConn{errors: []error{io.ErrClosedPipe}, closed: make(chan struct{})}
	next := &udpLifecycleConn{closed: make(chan struct{}), reply: make(chan net.Addr, 1)}
	proxy.sockets <- dead
	proxy.sockets <- next
	initialStatus := Status()
	initialProxies, initialProviders := UpdateProxies(map[string]C.Proxy{key: proxy}, nil)
	OnRunning()
	defer func() {
		_ = dead.Close()
		_ = next.Close()
		status.Store(initialStatus)
		UpdateProxies(initialProxies, initialProviders)
	}()

	send := func(reply chan struct{}) {
		packet := &udpLifecyclePacket{metadata: &C.Metadata{
			NetWork: C.UDP, Type: C.INNER, SpecialProxy: key,
			DstIP: netip.MustParseAddr("127.0.0.1"), DstPort: 8900,
		}, key: key, reply: reply}
		handleUDPConn(packet)
	}
	send(nil)
	select {
	case <-dead.closed:
	case <-time.After(time.Second):
		t.Fatal("dead outbound was not closed")
	}
	reply := make(chan struct{}, 1)
	require.Eventually(t, func() bool {
		send(reply)
		select {
		case <-reply:
			return true
		default:
			return false
		}
	}, time.Second, 5*time.Millisecond)
}

type udpPeerRecorder struct {
	peers chan netip.AddrPort
}

func (w udpPeerRecorder) WriteBack(data []byte, addr net.Addr) (int, error) {
	w.peers <- addr.(*net.UDPAddr).AddrPort()
	return len(data), nil
}

func TestUDPReverseNATSeparatesPortsOnTheSameResolvedAddress(t *testing.T) {
	local := netip.MustParseAddr("127.0.0.1")
	firstIP := netip.MustParseAddr("198.18.0.10")
	secondIP := netip.MustParseAddr("198.18.0.11")
	sender := newPacketSender()
	pc := &udpLifecycleConn{closed: make(chan struct{}), reply: make(chan net.Addr, 3)}
	peers := make(chan netip.AddrPort, 3)
	done := make(chan struct{})
	go func() {
		defer close(done)
		handleUDPToLocal(udpPeerRecorder{peers: peers}, pc, sender, t.Name(), netip.AddrPortFrom(local, 8900))
	}()
	defer func() {
		_ = pc.Close()
		<-done
	}()

	// Simulate the addresses after two fake-IP destinations resolve to the
	// same real server. Both peers belong to one client association.
	for i, ip := range []netip.Addr{firstIP, secondIP} {
		port := uint16(8900 + i)
		sender.AddMapping(&C.Metadata{DstIP: ip, DstPort: port}, &C.Metadata{DstIP: local, DstPort: port})
	}
	for _, port := range []uint16{8900, 8901, 8902} {
		pc.reply <- net.UDPAddrFromAddrPort(netip.AddrPortFrom(local, port))
	}
	for i, ip := range []netip.Addr{firstIP, secondIP, local} {
		select {
		case peer := <-peers:
			require.Equal(t, netip.AddrPortFrom(ip, uint16(8900+i)), peer)
		case <-time.After(time.Second):
			t.Fatal("UDP reply disappeared")
		}
	}
}

func TestUDPReverseNATRestoresUnambiguousReplyFromAnotherPort(t *testing.T) {
	local := netip.MustParseAddr("127.0.0.1")
	alias := netip.MustParseAddr("198.18.0.10")
	sender := newPacketSender()
	defer sender.Close()
	sender.AddMapping(&C.Metadata{DstIP: alias, DstPort: 8900}, &C.Metadata{DstIP: local, DstPort: 8900})
	require.Equal(t, alias, sender.RestoreReadFrom(netip.AddrPortFrom(local, 8901)))
}
