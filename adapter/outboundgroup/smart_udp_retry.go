package outboundgroup

import (
	"net"
	"net/netip"
	"sync/atomic"
	"time"

	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
)

// One NAT association may carry several destinations. Only the opening
// endpoint supplies evidence for its pin.
type udpPathConn struct {
	C.PacketConn
	path *smart.UDPPath
	ip   netip.Addr
	port uint16
	peer atomic.Pointer[netip.AddrPort]
	sent atomic.Bool
}

func udpPeer(addr net.Addr) netip.AddrPort {
	if udp, ok := addr.(*net.UDPAddr); ok && udp != nil {
		ap := udp.AddrPort()
		return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port())
	}
	return netip.AddrPort{}
}

func (c *udpPathConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	ap := udpPeer(addr)
	if !ap.IsValid() || ap.Port() != c.port || (c.ip.IsValid() && c.ip != ap.Addr()) {
		return c.PacketConn.WriteTo(p, addr)
	}
	peer := c.peer.Load()
	if peer == nil {
		firstPeer := ap
		c.peer.CompareAndSwap(nil, &firstPeer)
		peer = c.peer.Load()
	}
	replies := c.path.Replies()
	n, err := c.PacketConn.WriteTo(p, addr)
	if n > 0 && err == nil && *peer == ap {
		first := !c.sent.Load() && c.sent.CompareAndSwap(false, true)
		c.path.Sent(replies, time.Now(), first, udpFailureTTL)
	}
	return n, err
}

func (c *udpPathConn) onReply(addr net.Addr) {
	peer := c.peer.Load()
	if peer != nil && *peer == udpPeer(addr) {
		c.path.Replied()
	}
}

func (c *udpPathConn) ReadFrom(p []byte) (int, net.Addr, error) {
	n, addr, err := c.PacketConn.ReadFrom(p)
	if err == nil {
		c.onReply(addr)
	}
	return n, addr, err
}

func (c *udpPathConn) WaitReadFrom() ([]byte, func(), net.Addr, error) {
	data, put, addr, err := c.PacketConn.WaitReadFrom()
	if err == nil {
		c.onReply(addr)
	}
	return data, put, addr, err
}
