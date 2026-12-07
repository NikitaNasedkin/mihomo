package outboundgroup

import (
	"context"
	"errors"
	"net/netip"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
	"github.com/stretchr/testify/require"
)

type auditFailProxy struct {
	*pinTestProxy
	failedPort uint16
}

func TestSmartPreviewDoesNotConsumeHalfOpen(t *testing.T) {
	a, b := newPinTestProxy('A'), newPinTestProxy('B')
	a.delay.Store(1)
	b.delay.Store(20)
	group := newLifecycleSmart(t, a, b)
	destination := lifecycleDestination(8888)
	group.classifyTarget(destination)
	target := destination.WildcardTarget
	storeExitEvidenceLabels(group, target)
	group.exitWatch.StoreTarget(target, "B", smart.ExitInfo{Region: "US", Key: "exit-b"}, time.Now())
	require.False(t, group.exitWatch.Note(target, "A"))
	require.False(t, group.exitWatch.Note(target, "witness"))
	require.True(t, group.exitWatch.NoteSuccess(target, "C"))
	require.True(t, group.exitWatch.Suspected(target, "A"))

	require.Same(t, a, group.Unwrap(destination, false))
	a.available.Store(false)
	expectPinTCPWithMetadata(t, group, destination, 'B')

	// An actual attempt claimed the recovery slot for B. During its lease
	// only A is now healthy, but cannot take the slot from B.
	a.available.Store(true)
	b.available.Store(false)
	ctx, cancel := context.WithTimeout(context.Background(), lifecycleTimeout)
	defer cancel()
	conn, err := group.DialContext(ctx, lifecycleDestination(8888))
	require.Error(t, err)
	require.Nil(t, conn)
	udp := lifecycleDestination(8888)
	udp.NetWork = C.UDP
	pc, err := group.ListenPacketContext(ctx, udp)
	require.Error(t, err)
	require.Nil(t, pc)
}

func (p *auditFailProxy) ListenPacketContext(ctx context.Context, metadata *C.Metadata) (C.PacketConn, error) {
	if metadata.DstPort == p.failedPort {
		return nil, lifecycleDialError
	}
	return p.pinTestProxy.ListenPacketContext(ctx, metadata)
}

func TestSmartPinFailedRefreshDoesNotFreezeTCPOrUDP(t *testing.T) {
	for _, network := range []C.NetWork{C.TCP, C.UDP} {
		t.Run(network.String(), func(t *testing.T) {
			const port = 8951
			a, b := newPinTestProxy('A'), newPinTestProxy('B')
			b.failPort = port
			group := newLifecycleSmart(t, a, &auditFailProxy{pinTestProxy: b, failedPort: port})
			destination := func() *C.Metadata {
				m := lifecycleDestination(port)
				m.NetWork = network
				return m
			}
			cache := group.store.Pins()
			initial := group.selectProxies(destination(), false)
			require.True(t, cache.Publish(initial.pin, 1, time.Now().Add(-time.Hour)))
			stale := group.planProxies(destination(), false, false)
			require.True(t, cache.StartRefresh(stale.pin))
			require.True(t, cache.FinishRefresh(stale.pin, []string{"B"}))

			ctx, cancel := context.WithTimeout(context.Background(), lifecycleTimeout)
			defer cancel()
			if network == C.TCP {
				_, err := group.DialContext(ctx, destination())
				require.ErrorIs(t, err, lifecycleDialError)
				expectPinTCPWithMetadata(t, group, destination(), 'A')
			} else {
				_, err := group.ListenPacketContext(ctx, destination())
				require.ErrorIs(t, err, lifecycleDialError)
				pc, err := group.ListenPacketContext(ctx, destination())
				require.NoError(t, err)
				defer pc.Close()
				require.Equal(t, "A", pc.Chains()[0])
			}
		})
	}
}

type auditResolveProxy struct {
	*pinTestProxy
	seen  chan netip.Addr
	setIP netip.Addr
	err   error
}

func (p *auditResolveProxy) ListenPacketContext(ctx context.Context, metadata *C.Metadata) (C.PacketConn, error) {
	p.seen <- metadata.DstIP
	metadata.DstIP = p.setIP
	if p.err != nil {
		return nil, p.err
	}
	return p.pinTestProxy.ListenPacketContext(ctx, metadata)
}

func TestSmartUDPFailedCandidateDoesNotPublishItsResolution(t *testing.T) {
	a := &auditResolveProxy{
		pinTestProxy: newPinTestProxy('A'), seen: make(chan netip.Addr, 1),
		setIP: netip.MustParseAddr("192.0.2.10"), err: errors.New("relay A unavailable"),
	}
	b := &auditResolveProxy{
		pinTestProxy: newPinTestProxy('B'), seen: make(chan netip.Addr, 1),
		setIP: netip.MustParseAddr("192.0.2.11"),
	}
	group := newLifecycleSmart(t, a, b)
	m := lifecycleDestination(8952)
	m.NetWork = C.UDP
	ctx, cancel := context.WithTimeout(context.Background(), lifecycleTimeout)
	defer cancel()
	conn, err := group.ListenPacketContext(ctx, m)
	require.NoError(t, err)
	defer conn.Close()
	require.Equal(t, "B", conn.Chains()[0])
	require.False(t, (<-a.seen).IsValid())
	require.False(t, (<-b.seen).IsValid(), "B must resolve the original destination with its own resolver")
	require.Equal(t, b.setIP, m.DstIP)
}

type auditTCPOnlyProxy struct{ *pinTestProxy }

func (*auditTCPOnlyProxy) SupportUDP() bool { return false }

func TestSmartUDPDoesNotUseTCPOnlyOutbounds(t *testing.T) {
	proxy := &auditTCPOnlyProxy{newPinTestProxy('A')}
	group := newLifecycleSmart(t, proxy)
	destination := lifecycleDestination(8953)
	destination.NetWork = C.UDP
	for _, selection := range []string{"", proxy.Name()} {
		group.ForceSet(selection)
		conn, err := group.ListenPacketContext(context.Background(), destination.Clone())
		if conn != nil {
			_ = conn.Close()
		}
		require.ErrorIs(t, err, errSmartNoCandidate)
		require.Nil(t, conn)
		require.Nil(t, group.Unwrap(destination.Clone(), false))
	}
}
