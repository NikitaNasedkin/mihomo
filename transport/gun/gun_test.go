package gun

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/metacubex/http"
)

func TestDialWithTransportReturnsDialError(t *testing.T) {
	dialError := errors.New("test dial refused")
	transport := NewTransport(func(context.Context, string, string) (net.Conn, error) {
		return nil, dialError
	}, nil, &Config{Host: "127.0.0.1:1"})
	t.Cleanup(func() { _ = transport.Close() })
	client := NewClient(func() *Transport { return transport }, 1, 0, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	conn, err := client.DialWithTransport(ctx)
	if conn != nil {
		_ = conn.Close()
	}
	if !errors.Is(err, dialError) || conn != nil || transport.count.Load() != 0 {
		t.Fatalf("DialWithTransport returned conn=%v, err=%v, active=%d", conn, err, transport.count.Load())
	}
}

func TestDialWithTransportCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	release := make(chan struct{})
	defer close(release)
	transport := NewTransport(func(context.Context, string, string) (net.Conn, error) {
		cancel()
		<-release
		return nil, errors.New("test dial released")
	}, nil, &Config{Host: "127.0.0.1:1"})
	t.Cleanup(func() { _ = transport.Close() })
	client := NewClient(func() *Transport { return transport }, 1, 0, 0)
	conn, err := client.DialWithTransport(ctx)
	if conn != nil {
		_ = conn.Close()
	}
	if !errors.Is(err, context.Canceled) || conn != nil || transport.count.Load() != 0 {
		t.Fatalf("DialWithTransport returned conn=%v, err=%v, active=%d", conn, err, transport.count.Load())
	}
}

func TestDialWithTransportAllowsServerToWaitForPayload(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	const payload = "hello"
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	server := &http.Server{
		Protocols: protocols,
		Handler: NewServerHandler(ServerOption{ServiceName: "GunService", ConnHandler: func(conn net.Conn) {
			data := make([]byte, len(payload))
			if _, err := io.ReadFull(conn, data); err == nil {
				_, _ = conn.Write(data)
			}
		}}),
	}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	client := NewClient(func() *Transport {
		return NewTransport(new(net.Dialer).DialContext, nil, &Config{Host: listener.Addr().String()})
	}, 1, 0, 0)
	t.Cleanup(func() { _ = client.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	conn, err := client.DialWithTransport(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	cancel()
	if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(conn, payload); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, len(payload))
	if _, err := io.ReadFull(conn, data); err != nil || string(data) != payload {
		t.Fatalf("ReadFull returned %q, %v", data, err)
	}
}
