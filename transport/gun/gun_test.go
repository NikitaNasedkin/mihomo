package gun

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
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
	dialDone := make(chan error, 1)
	transport := NewTransport(func(dialCtx context.Context, _ string, _ string) (net.Conn, error) {
		cancel()
		<-dialCtx.Done()
		dialDone <- dialCtx.Err()
		return nil, dialCtx.Err()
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
	select {
	case err := <-dialDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("transport dial ended with %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("transport dial did not receive request cancellation")
	}
}

func TestDialWithTransportReturnsHeaderWriteError(t *testing.T) {
	headerError := errors.New("test HTTP/2 HEADERS write failed")
	dialed, peer := net.Pipe()
	defer peer.Close()
	defer dialed.Close()
	go func() { _, _ = io.Copy(io.Discard, peer) }()

	transport := NewTransport(func(context.Context, string, string) (net.Conn, error) {
		return &headerFailConn{Conn: dialed, err: headerError}, nil
	}, nil, &Config{Host: "127.0.0.1:1"})
	t.Cleanup(func() { _ = transport.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	conn, err := transport.dial(ctx, true)
	if conn != nil {
		_ = conn.Close()
	}
	if !errors.Is(err, headerError) || conn != nil {
		t.Fatalf("dial returned conn=%v, err=%v", conn, err)
	}
}

type headerFailConn struct {
	net.Conn
	err error
}

func (c *headerFailConn) Write(p []byte) (int, error) {
	// The initial write is the HTTP/2 preface and settings. The small
	// request's HEADERS frame starts its own write (type 0x1).
	if len(p) >= 9 && p[3] == 0x1 {
		return 0, c.err
	}
	return c.Conn.Write(p)
}

func TestDialWithTransportBoundsBlockedHeaderWrite(t *testing.T) {
	dialed, peer := net.Pipe()
	defer peer.Close()
	defer dialed.Close()
	go func() {
		// Accept the preface and settings, then stop reading before HEADERS.
		var preface [512]byte
		_, _ = peer.Read(preface[:])
	}()

	transport := NewTransport(func(context.Context, string, string) (net.Conn, error) {
		return dialed, nil
	}, nil, &Config{Host: "127.0.0.1:1"})
	t.Cleanup(func() { _ = transport.Close() })
	if transport.transport.HTTP2.WriteByteTimeout <= 0 {
		t.Fatal("HTTP/2 writes have no timeout")
	}
	transport.transport.HTTP2.WriteByteTimeout = 100 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	conn, err := transport.dial(ctx, true)
	if conn != nil {
		_ = conn.Close()
	}
	if !errors.Is(err, os.ErrDeadlineExceeded) || conn != nil {
		t.Fatalf("dial returned conn=%v, err=%v", conn, err)
	}
}

func TestCloseCancelsRequestBeforeClosingResponseBody(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	conn := &Conn{
		cancelRequest: cancel,
		reader:        responseBodyWithContext{Reader: http.NoBody, ctx: ctx},
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
}

type responseBodyWithContext struct {
	io.Reader
	ctx context.Context
}

func (b responseBodyWithContext) Close() error {
	if b.ctx.Err() == nil {
		return errors.New("request is still active during response body close")
	}
	return nil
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
