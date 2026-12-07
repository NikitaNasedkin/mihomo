package tunnel

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"sync"
	"syscall"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

type packetSender struct {
	ctx    context.Context
	cancel context.CancelFunc
	ch     chan C.PacketAdapter
	sendMu sync.Mutex

	// destination NAT mapping
	originToTarget map[udpDestination]netip.Addr
	targetToOrigin map[netip.AddrPort]netip.Addr
	uniqueOrigin   map[netip.Addr]netip.Addr
	mappingMutex   sync.RWMutex
}

type udpDestination struct {
	host string
	port uint16
}

// newPacketSender return a chan based C.PacketSender
// It ensures that packets can be sent sequentially and without blocking
func newPacketSender() C.PacketSender {
	ctx, cancel := context.WithCancel(context.Background())
	ch := make(chan C.PacketAdapter, senderCapacity)
	return &packetSender{
		ctx:    ctx,
		cancel: cancel,
		ch:     ch,

		originToTarget: make(map[udpDestination]netip.Addr),
		targetToOrigin: make(map[netip.AddrPort]netip.Addr),
		uniqueOrigin:   make(map[netip.Addr]netip.Addr),
	}
}

func (s *packetSender) AddMapping(originMetadata *C.Metadata, metadata *C.Metadata) {
	s.mappingMutex.Lock()
	defer s.mappingMutex.Unlock()
	originKey := udpDestination{host: originMetadata.String(), port: originMetadata.DstPort}
	originAddr := originMetadata.DstIP.Unmap()
	targetAddr := metadata.DstIP.Unmap()
	if addr := s.originToTarget[originKey]; !addr.IsValid() { // overwrite only if the record is illegal
		s.originToTarget[originKey] = targetAddr
	}
	if !originAddr.IsValid() || !targetAddr.IsValid() {
		return
	}
	peer := netip.AddrPortFrom(targetAddr, metadata.DstPort)
	if _, exists := s.targetToOrigin[peer]; !exists {
		s.targetToOrigin[peer] = originAddr
	}
	previous, known := s.uniqueOrigin[targetAddr]
	if !known {
		s.uniqueOrigin[targetAddr] = originAddr
	} else if previous != originAddr {
		// Different fake IPs resolved to this address. An unknown source
		// port is no longer enough to identify either fake IP.
		s.uniqueOrigin[targetAddr] = netip.Addr{}
	}
}

func (s *packetSender) RestoreReadFrom(peer netip.AddrPort) netip.Addr {
	s.mappingMutex.RLock()
	defer s.mappingMutex.RUnlock()
	if originAddr := s.targetToOrigin[peer]; originAddr.IsValid() {
		return originAddr
	}
	if originAddr := s.uniqueOrigin[peer.Addr()]; originAddr.IsValid() {
		return originAddr
	}
	return peer.Addr()
}

func (s *packetSender) processPacket(pc C.PacketConn, packet C.PacketAdapter) error {
	defer packet.Drop()
	metadata := packet.Metadata()

	var addr *net.UDPAddr

	s.mappingMutex.RLock()
	targetAddr := s.originToTarget[udpDestination{host: metadata.String(), port: metadata.DstPort}]
	s.mappingMutex.RUnlock()

	if targetAddr.IsValid() {
		addr = net.UDPAddrFromAddrPort(netip.AddrPortFrom(targetAddr, metadata.DstPort))
	}

	if addr == nil {
		originMetadata := metadata  // save origin metadata
		metadata = metadata.Clone() // don't modify PacketAdapter's metadata

		_ = preHandleMetadata(metadata) // error was pre-checked
		metadata = metadata.Pure()
		if metadata.Host != "" {
			// TODO: ResolveUDP may take a long time to block the Process loop
			//       but we want keep sequence sending so can't open a new goroutine
			if err := pc.ResolveUDP(s.ctx, metadata); err != nil {
				log.Warnln("[UDP] Resolve Ip error: %s", err)
				return nil
			}
		}

		if !metadata.DstIP.IsValid() {
			log.Warnln("[UDP] Destination ip not valid: %#v", metadata)
			return nil
		}
		s.AddMapping(originMetadata, metadata)
		addr = metadata.UDPAddr()
	}
	return handleUDPToRemote(packet, pc, addr)
}

func (s *packetSender) Process(pc C.PacketConn, proxy C.WriteBackProxy) {
	for {
		select {
		case <-s.ctx.Done():
			return // sender closed
		case packet := <-s.ch:
			if proxy != nil {
				proxy.UpdateWriteBack(packet)
			}
			err := s.processPacket(pc, packet)
			// A UDP address or datagram error does not imply the relay is dead.
			// Close an unusable transport to wake its reader, which owns NAT cleanup.
			if errors.Is(err, net.ErrClosed) || errors.Is(err, io.ErrClosedPipe) ||
				errors.Is(err, io.EOF) || errors.Is(err, syscall.EPIPE) {
				_ = pc.Close()
				return
			}
		}
	}
}

func (s *packetSender) dropAll() {
	for {
		select {
		case data := <-s.ch:
			data.Drop() // drop all data still in chan
		default:
			return // no data, exit goroutine
		}
	}
}

func (s *packetSender) Send(packet C.PacketAdapter) {
	s.sendMu.Lock()
	select {
	case <-s.ctx.Done():
	default:
		select {
		case s.ch <- packet:
			s.sendMu.Unlock()
			return
		default:
		}
	}
	s.sendMu.Unlock()
	packet.Drop()
}

func (s *packetSender) Close() {
	s.sendMu.Lock()
	s.cancel()
	s.sendMu.Unlock()
	s.dropAll()
}

func (s *packetSender) DoSniff(metadata *C.Metadata) error { return nil }

func handleUDPToRemote(packet C.UDPPacket, pc C.PacketConn, addr *net.UDPAddr) error {
	if addr == nil {
		return errors.New("udp addr invalid")
	}

	if _, err := pc.WriteTo(packet.Data(), addr); err != nil {
		return err
	}
	// reset timeout
	_ = pc.SetReadDeadline(time.Now().Add(udpTimeout))

	return nil
}

func handleUDPToLocal(writeBack C.WriteBack, pc C.PacketConn, sender C.PacketSender, key string, oAddrPort netip.AddrPort) {
	defer func() {
		sender.Close()
		_ = pc.Close()
		closeAllLocalCoon(key)
		natTable.Delete(key)
	}()

	for {
		_ = pc.SetReadDeadline(time.Now().Add(udpTimeout))
		data, put, from, err := pc.WaitReadFrom()
		if err != nil {
			if put != nil {
				put()
			}
			return
		}

		fromUDPAddr, isUDPAddr := from.(*net.UDPAddr)
		if !isUDPAddr {
			fromUDPAddr = net.UDPAddrFromAddrPort(oAddrPort) // oAddrPort was Unmapped
			log.Warnln("server return a [%T](%s) which isn't a *net.UDPAddr, force replace to (%s), this may be caused by a wrongly implemented server", from, from, oAddrPort)
		} else if fromUDPAddr == nil {
			fromUDPAddr = net.UDPAddrFromAddrPort(oAddrPort) // oAddrPort was Unmapped
			log.Warnln("server return a nil *net.UDPAddr, force replace to (%s), this may be caused by a wrongly implemented server", oAddrPort)
		}

		fromAddrPort := fromUDPAddr.AddrPort()
		fromAddrPort = netip.AddrPortFrom(fromAddrPort.Addr().Unmap(), fromAddrPort.Port())
		fromAddrPort = netip.AddrPortFrom(sender.RestoreReadFrom(fromAddrPort), fromAddrPort.Port())

		_, err = writeBack.WriteBack(data, net.UDPAddrFromAddrPort(fromAddrPort))
		if put != nil {
			put()
		}
		if err != nil {
			return
		}
	}
}

func closeAllLocalCoon(lAddr string) {
	natTable.RangeForLocalConn(lAddr, func(key string, value *net.UDPConn) bool {
		conn := value

		conn.Close()
		log.Debugln("Closing TProxy local conn... lAddr=%s rAddr=%s", lAddr, key)
		return true
	})
}

func handleSocket(inbound, outbound net.Conn) {
	N.Relay(inbound, outbound)
}
