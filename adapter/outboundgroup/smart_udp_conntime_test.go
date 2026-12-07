package outboundgroup

import (
	"context"
	"io"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/adapter/provider"
	"github.com/metacubex/mihomo/component/resolver"
	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/listener/sing"
	"github.com/metacubex/mihomo/listener/sing_vless"
	"github.com/metacubex/mihomo/transport/gun"

	"github.com/metacubex/http/httptest"
	"github.com/metacubex/sing/common/bufio"
	M "github.com/metacubex/sing/common/metadata"
	N "github.com/metacubex/sing/common/network"
	"github.com/metacubex/tls"
	"github.com/stretchr/testify/require"
)

const smartVlessTestUUID = "df360ffa-2b12-4754-87c4-d3a6c45ffe44"

func TestSmartVlessUDPFallsBackAfterStalledTLS(t *testing.T) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	gotClientHello := make(chan struct{})
	stalledClosed := make(chan error, 1)
	go func() {
		conn, err := listener.AcceptTCP()
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(C.DefaultUDPTimeout))
		var firstByte [1]byte
		if _, err := io.ReadFull(conn, firstByte[:]); err == nil {
			close(gotClientHello)
			// Read the ClientHello but deliberately send no TLS response.
			_, err := io.Copy(io.Discard, conn)
			stalledClosed <- err
		}
	}()

	stalled := newSmartVlessGRPC(t, "stalled", listener.Addr())
	healthy := newSmartVlessGRPC(t, "healthy", smartVlessEchoServer(t, 0))
	group := newLifecycleSmart(t, stalled, healthy)
	metadata := smartVlessUDPDestination()
	group.classifyTarget(metadata)
	group.store.StorePrefetchResult(group.Name(), group.configName, metadata.SmartTarget, true,
		[]string{stalled.Name(), healthy.Name()}, []float64{1, 0.9})

	requireSmartVlessUDPEcho(t, group, metadata, 2*time.Second, healthy.Name(), group.Name())
	select {
	case <-gotClientHello:
	default:
		t.Fatal("Smart did not attempt TLS on the first candidate")
	}
	select {
	case err := <-stalledClosed:
		require.NoError(t, err, "stalled dial must close after the fallback wins")
	case <-time.After(lifecycleTimeout):
		t.Fatal("stalled dial did not close")
	}
}

func TestSmartVlessUDPKeepsSlowPrimaryWhenFallbackFails(t *testing.T) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	fallbackTried := make(chan struct{})
	go func() {
		conn, err := listener.AcceptTCP()
		if err == nil {
			_ = conn.Close()
			close(fallbackTried)
		}
	}()

	// This handshake needs more than half of the total UDP dial budget.
	primary := newSmartVlessGRPC(t, "slow", smartVlessEchoServer(t, 3200*time.Millisecond))
	fallback := newSmartVlessGRPC(t, "failed", listener.Addr())
	group := newLifecycleSmart(t, primary, fallback)
	metadata := smartVlessUDPDestination()
	group.classifyTarget(metadata)
	group.store.StorePrefetchResult(group.Name(), group.configName, metadata.SmartTarget, true,
		[]string{primary.Name(), fallback.Name()}, []float64{1, 0.9})

	requireSmartVlessUDPEcho(t, group, metadata, C.DefaultUDPTimeout, primary.Name(), group.Name())
	select {
	case <-fallbackTried:
	default:
		t.Fatal("Smart did not try the fallback while the primary was opening")
	}
}

func TestSmartVlessUDPThroughSelectorWithShortHistory(t *testing.T) {
	proxy := newSmartVlessGRPC(t, "cold", smartVlessEchoServer(t, 350*time.Millisecond))
	proxies := []C.Proxy{proxy}
	check := provider.NewHealthCheck(proxies, "", 0, 0, false, nil)
	members, err := provider.NewCompatibleProvider(t.Name(), proxies, check)
	require.NoError(t, err)
	t.Cleanup(func() { _ = members.Close() })
	selector, err := NewSelector(GroupCommonOption{Name: "select"}, SelectorOption{}, proxy, []P.ProxyProvider{members})
	require.NoError(t, err)
	// Give Smart a second candidate so it dials the selector only once.
	// Otherwise a retry could reuse the connection from a timed-out attempt.
	fallback := newLifecycleProxy('B')
	group := newLifecycleSmart(t, adapter.NewProxy(selector), fallback)
	metadata := smartVlessUDPDestination()
	group.classifyTarget(metadata)
	key := smart.FormatDBKey(smart.KeyTypeStats, group.configName, group.Name(), metadata.SmartTarget, selector.Name())
	group.store.GetOrCreateAtomicRecord(key, group.Name(), group.configName, metadata.SmartTarget, selector.Name()).SetConnectTime(22)
	group.store.StorePrefetchResult(group.Name(), group.configName, metadata.SmartTarget, true,
		[]string{selector.Name(), fallback.Name()}, []float64{1, 0.9})

	requireSmartVlessUDPEcho(t, group, metadata, C.DefaultUDPTimeout, proxy.Name(), selector.Name(), group.Name())
}

func TestSmartUDPClosesLateConnectionAndKeepsWinnerAddress(t *testing.T) {
	loserAddress := netip.MustParseAddr("127.0.0.2")
	winnerAddress := netip.MustParseAddr("127.0.0.3")
	loserClosed := make(chan struct{})
	primary := &testUDPDialProxy{Proxy: newLifecycleProxy('A'), dial: func(ctx context.Context, metadata *C.Metadata) (C.PacketConn, error) {
		metadata.DstIP = loserAddress
		<-ctx.Done()
		return &testUDPDialConn{closed: loserClosed}, nil
	}}
	winner := &testUDPDialConn{closed: make(chan struct{})}
	fallback := &testUDPDialProxy{Proxy: newLifecycleProxy('B'), dial: func(_ context.Context, metadata *C.Metadata) (C.PacketConn, error) {
		metadata.DstIP = winnerAddress
		return winner, nil
	}}

	group := newLifecycleSmart(t, primary, fallback)
	metadata := smartVlessUDPDestination()
	group.classifyTarget(metadata)
	group.store.StorePrefetchResult(group.Name(), group.configName, metadata.SmartTarget, true,
		[]string{primary.Name(), fallback.Name()}, []float64{1, 0.9})

	ctx, cancel := context.WithTimeout(context.Background(), lifecycleTimeout)
	defer cancel()
	conn, err := group.ListenPacketContext(ctx, metadata)
	require.NoError(t, err)
	defer conn.Close()
	require.Equal(t, winnerAddress, metadata.DstIP)
	select {
	case <-loserClosed:
	case <-ctx.Done():
		t.Fatal("late connection from the canceled attempt was not closed")
	}
	select {
	case <-winner.closed:
		t.Fatal("winner was closed along with the canceled attempt")
	default:
	}
}

func TestSmartUDPLeavesEarlierAttemptEligibleAfterTerminalFallbackError(t *testing.T) {
	fallbackTried := make(chan struct{})
	winner := &testUDPDialConn{closed: make(chan struct{})}
	primary := &testUDPDialProxy{Proxy: newLifecycleProxy('A'), dial: func(ctx context.Context, _ *C.Metadata) (C.PacketConn, error) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-fallbackTried:
			return winner, nil
		}
	}}
	fallback := &testUDPDialProxy{Proxy: newLifecycleProxy('B'), dial: func(context.Context, *C.Metadata) (C.PacketConn, error) {
		close(fallbackTried)
		return nil, resolver.ErrIPVersion
	}}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	proxies := []C.Proxy{primary, fallback}
	group := newLifecycleSmart(t, proxies...)
	result := group.dialUDPCandidates(ctx, proxies, *smartVlessUDPDestination(), func(smartUDPDialResult) {})
	require.NoError(t, result.err)
	require.Same(t, winner, result.pc)
	require.NoError(t, result.pc.Close())
}

type testUDPDialProxy struct {
	C.Proxy
	dial func(context.Context, *C.Metadata) (C.PacketConn, error)
}

func (p *testUDPDialProxy) ListenPacketContext(ctx context.Context, metadata *C.Metadata) (C.PacketConn, error) {
	return p.dial(ctx, metadata)
}

type testUDPDialConn struct {
	C.PacketConn
	closed chan struct{}
}

func (c *testUDPDialConn) AppendToChains(C.ProxyAdapter) {}

func (c *testUDPDialConn) Close() error {
	close(c.closed)
	return nil
}

func smartVlessUDPDestination() *C.Metadata {
	metadata := lifecycleDestination(8952)
	metadata.NetWork = C.UDP
	metadata.Host = ""
	metadata.DstIP = netip.MustParseAddr("127.0.0.1")
	return metadata
}

func newSmartVlessGRPC(t *testing.T, name string, addr net.Addr) C.Proxy {
	t.Helper()
	proxy, err := adapter.ParseProxy(map[string]any{
		"name": name, "type": "vless", "server": "127.0.0.1", "port": addr.(*net.TCPAddr).Port,
		"uuid": smartVlessTestUUID, "network": "grpc", "tls": true, "skip-cert-verify": true, "udp": true,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = proxy.Close() })
	return proxy
}

func smartVlessEchoServer(t *testing.T, handshakeDelay time.Duration) net.Addr {
	t.Helper()
	service := sing_vless.NewService[string](sing.FnHandler{
		NewPacketConnectionFn: func(_ context.Context, conn N.PacketConn, _ M.Metadata) error {
			pc := bufio.NewNetPacketConn(conn)
			var data [64]byte
			n, addr, err := pc.ReadFrom(data[:])
			if err != nil {
				return err
			}
			_, err = pc.WriteTo(data[:n], addr)
			return err
		},
	})
	service.UpdateUsers([]string{"test"}, []string{smartVlessTestUUID}, []string{""})
	server := httptest.NewUnstartedServer(gun.NewServerHandler(gun.ServerOption{
		ServiceName: "GunService",
		ConnHandler: func(conn net.Conn) {
			_ = service.NewConnection(context.Background(), conn, M.Metadata{})
		},
	}))
	server.EnableHTTP2 = true
	server.TLS = &tls.Config{GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
		time.Sleep(handshakeDelay)
		return nil, nil
	}}
	server.StartTLS()
	t.Cleanup(server.Close)
	return server.Listener.Addr()
}

func requireSmartVlessUDPEcho(t *testing.T, group *Smart, metadata *C.Metadata, dialBudget time.Duration, chain ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), dialBudget)
	conn, err := group.ListenPacketContext(ctx, metadata)
	cancel()
	require.NoError(t, err)
	defer conn.Close()
	require.Equal(t, C.Chain(chain), conn.Chains())
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(lifecycleTimeout)))
	payload := []byte("UDP over gRPC")
	_, err = conn.WriteTo(payload, metadata.UDPAddr())
	require.NoError(t, err)
	var reply [64]byte
	n, _, err := conn.ReadFrom(reply[:])
	require.NoError(t, err)
	require.Equal(t, payload, reply[:n])
}
