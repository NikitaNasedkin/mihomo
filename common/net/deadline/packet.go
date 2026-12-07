package deadline

import (
	"net"
	"os"
	"runtime"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/common/net/packet"
)

type readResult struct {
	data []byte
	addr net.Addr
	err  error
}

type NetPacketConn struct {
	net.PacketConn
	deadline     atomic.TypedValue[time.Time]
	pipeDeadline PipeDeadline
	disablePipe  atomic.Bool
	inRead       atomic.Bool
	resultCh     chan any
	closed       chan struct{}
	deadlineMu   sync.Mutex
	closeOnce    sync.Once
	closeErr     error
}

func NewNetPacketConn(pc net.PacketConn) net.PacketConn {
	npc := &NetPacketConn{
		PacketConn:   pc,
		pipeDeadline: MakePipeDeadline(),
		resultCh:     make(chan any, 1),
		closed:       make(chan struct{}),
	}
	npc.resultCh <- nil
	if enhancePC, isEnhance := pc.(packet.EnhancePacketConn); isEnhance {
		epc := &EnhancePacketConn{
			NetPacketConn: npc,
			enhancePacketConn: enhancePacketConn{
				netPacketConn:     npc,
				enhancePacketConn: enhancePC,
			},
		}
		if singPC, isSingPC := pc.(packet.SingPacketConn); isSingPC {
			return &EnhanceSingPacketConn{
				EnhancePacketConn: epc,
				singPacketConn: singPacketConn{
					netPacketConn:  npc,
					singPacketConn: singPC,
				},
			}
		}
		return epc
	}
	if singPC, isSingPC := pc.(packet.SingPacketConn); isSingPC {
		return &SingPacketConn{
			NetPacketConn: npc,
			singPacketConn: singPacketConn{
				netPacketConn:  npc,
				singPacketConn: singPC,
			},
		}
	}
	return npc
}

func (c *NetPacketConn) ReadFrom(p []byte) (n int, addr net.Addr, err error) {
FOR:
	for {
		select {
		case result := <-c.resultCh:
			if result != nil {
				if result, ok := result.(*readResult); ok {
					n = copy(p, result.data)
					addr = result.addr
					err = result.err
					c.resultCh <- nil // finish cache read
					return
				}
				c.deliver(result) // another type of read
				runtime.Gosched() // allowing other goroutines to run
				continue FOR
			} else {
				c.resultCh <- nil
				break FOR
			}
		case <-c.pipeDeadline.Wait():
			return 0, nil, os.ErrDeadlineExceeded
		case <-c.closed:
			return 0, nil, net.ErrClosed
		}
	}

	if c.disablePipe.Load() {
		return c.PacketConn.ReadFrom(p)
	} else if c.deadline.Load().IsZero() {
		c.inRead.Store(true)
		defer c.inRead.Store(false)
		n, addr, err = c.PacketConn.ReadFrom(p)
		return
	}

	select {
	case result := <-c.resultCh:
		if result == nil {
			go c.pipeReadFrom(len(p))
		} else {
			c.deliver(result)
		}
	case <-c.closed:
		return 0, nil, net.ErrClosed
	}

	return c.ReadFrom(p)
}

func (c *NetPacketConn) pipeReadFrom(size int) {
	buffer := make([]byte, size)
	n, addr, err := c.PacketConn.ReadFrom(buffer)
	buffer = buffer[:n]
	result := &readResult{}
	result.data = buffer
	result.addr = addr
	result.err = err
	c.deliver(result)
}

func (c *NetPacketConn) deliver(result any) {
	if isClosedChan(c.closed) {
		releasePacketResult(result)
		return
	}
	select {
	case c.resultCh <- result:
		// If Close drained the queue before this send, ownership is still
		// ours. If a reader has already received the result, it owns it.
		if isClosedChan(c.closed) {
			c.discardPending()
		}
	case <-c.closed:
		releasePacketResult(result)
	}
}

func (c *NetPacketConn) discardPending() {
	select {
	case result := <-c.resultCh:
		releasePacketResult(result)
	default:
	}
}

func releasePacketResult(result any) {
	switch result := result.(type) {
	case *enhanceReadResult:
		if result.put != nil {
			result.put()
		}
	case *singReadResult:
		if result.buffer != nil {
			result.buffer.Release()
		}
	case *singWaitReadResult:
		if result.buffer != nil {
			result.buffer.Release()
		}
	}
}

func (c *NetPacketConn) Close() error {
	c.closeOnce.Do(func() {
		c.deadlineMu.Lock()
		close(c.closed)
		c.pipeDeadline.Set(time.Time{})
		c.deadlineMu.Unlock()
		c.discardPending()
		c.closeErr = c.PacketConn.Close()
	})
	return c.closeErr
}

func (c *NetPacketConn) SetReadDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	if isClosedChan(c.closed) {
		c.deadlineMu.Unlock()
		return net.ErrClosed
	}
	if c.disablePipe.Load() || c.inRead.Load() {
		c.disablePipe.Store(true)
		c.deadlineMu.Unlock()
		return c.PacketConn.SetReadDeadline(t)
	}
	c.deadline.Store(t)
	c.pipeDeadline.Set(t)
	c.deadlineMu.Unlock()
	return nil
}

func (c *NetPacketConn) ReaderReplaceable() bool {
	select {
	case result := <-c.resultCh:
		c.deliver(result)
		if result != nil {
			return false // cache reading
		} else {
			break
		}
	default:
		return false // pipe reading
	}
	return c.disablePipe.Load() || c.deadline.Load().IsZero()
}

func (c *NetPacketConn) WriterReplaceable() bool {
	return true
}

func (c *NetPacketConn) Upstream() any {
	return c.PacketConn
}

func (c *NetPacketConn) NeedAdditionalReadDeadline() bool {
	return false
}
