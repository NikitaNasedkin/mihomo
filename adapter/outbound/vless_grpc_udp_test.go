package outbound

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"

	C "github.com/metacubex/mihomo/constant"
)

func TestVlessGRPCUDPReportsRefusedTransport(t *testing.T) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	proxy, err := NewVless(VlessOption{
		Name: "local-test", Server: "127.0.0.1", Port: port, UDP: true,
		UUID: "df360ffa-2b12-4754-87c4-d3a6c45ffe44", Network: "grpc",
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = proxy.Close() })
	// Older Windows Go versions can take over two seconds to report a refusal.
	ctx, cancel := context.WithTimeout(context.Background(), C.DefaultUDPTimeout)
	defer cancel()
	conn, err := proxy.ListenPacketContext(ctx, &C.Metadata{
		NetWork: C.UDP, DstIP: netip.MustParseAddr("127.0.0.1"), DstPort: 9,
	})
	if conn != nil {
		_ = conn.Close()
	}
	var dialError *net.OpError
	if conn != nil || !errors.As(err, &dialError) || dialError.Op != "dial" {
		t.Fatalf("ListenPacketContext returned conn=%v, err=%v", conn, err)
	}
}
