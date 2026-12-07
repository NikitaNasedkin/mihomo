package deadline

import (
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/net/packet"
	"github.com/metacubex/sing/common/buf"
	M "github.com/metacubex/sing/common/metadata"
	"github.com/stretchr/testify/require"
)

type delayedPacket struct {
	net.PacketConn
	started chan struct{}
	release chan struct{}
	put     chan struct{}
	once    sync.Once
}

func (pc *delayedPacket) WaitReadFrom() ([]byte, func(), net.Addr, error) {
	close(pc.started)
	<-pc.release
	return []byte{1}, func() { close(pc.put) }, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 9750}, nil
}

func (pc *delayedPacket) Close() error {
	pc.once.Do(func() { close(pc.release) })
	return nil
}

func TestPacketDeadlineCloseReleasesLateResult(t *testing.T) {
	underlying := &delayedPacket{started: make(chan struct{}), release: make(chan struct{}), put: make(chan struct{})}
	conn := NewEnhancePacketConn(underlying)
	defer conn.Close()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Hour)))
	done := make(chan error, 1)
	go func() {
		_, put, _, err := conn.WaitReadFrom()
		if put != nil {
			put()
		}
		done <- err
	}()
	select {
	case <-underlying.started:
	case <-time.After(time.Second):
		t.Fatal("read did not reach underlying transport")
	}
	require.NoError(t, conn.SetReadDeadline(time.Now()))
	select {
	case err := <-done:
		require.ErrorIs(t, err, os.ErrDeadlineExceeded)
	case <-time.After(time.Second):
		t.Fatal("synthetic read deadline failed to wake the caller")
	}
	require.NoError(t, conn.Close())
	select {
	case <-underlying.put:
	case <-time.After(time.Second):
		t.Fatal("buffer returned after timeout was retained by the closed connection")
	}
}

func TestPacketDeadlineRenewalKeepsPendingDatagram(t *testing.T) {
	underlying := &delayedPacket{started: make(chan struct{}), release: make(chan struct{}), put: make(chan struct{})}
	conn := NewEnhancePacketConn(underlying)
	defer conn.Close()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Hour)))
	done := make(chan error, 1)
	go func() {
		_, _, _, err := conn.WaitReadFrom()
		done <- err
	}()
	select {
	case <-underlying.started:
	case <-time.After(time.Second):
		t.Fatal("read did not reach underlying transport")
	}
	require.NoError(t, conn.SetReadDeadline(time.Now()))
	select {
	case err := <-done:
		require.ErrorIs(t, err, os.ErrDeadlineExceeded)
	case <-time.After(time.Second):
		t.Fatal("synthetic read deadline failed to wake the caller")
	}
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Second)))
	require.NoError(t, underlying.Close())
	data, put, _, err := conn.WaitReadFrom()
	require.NoError(t, err)
	require.Equal(t, []byte{1}, data)
	require.NotNil(t, put)
	put()
}

type singDeadlineFixture struct {
	packet.SingPacketConn
	peer M.Socksaddr
}

func (pc *singDeadlineFixture) ReadPacket(buffer *buf.Buffer) (M.Socksaddr, error) {
	_, err := buffer.Write([]byte("udp"))
	return pc.peer, err
}

func (pc *singDeadlineFixture) Close() error { return nil }

func TestSingPacketDeadlineReturnsPendingDatagram(t *testing.T) {
	peer := M.ParseSocksaddr("127.0.0.1:9750")
	conn := NewSingPacketConn(&singDeadlineFixture{peer: peer})
	defer conn.Close()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Second)))
	buffer := buf.New()
	defer buffer.Release()
	got, err := conn.ReadPacket(buffer)
	require.NoError(t, err)
	require.Equal(t, peer, got)
	require.Equal(t, []byte("udp"), buffer.Bytes())
}
