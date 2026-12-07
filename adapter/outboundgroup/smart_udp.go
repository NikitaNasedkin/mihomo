package outboundgroup

import (
	"context"
	"errors"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel"
)

func (s *Smart) ListenPacketContext(ctx context.Context, metadata *C.Metadata) (C.PacketConn, error) {
	plan := s.selectProxies(metadata, true)
	proxies := plan.proxies
	if len(proxies) == 0 {
		return nil, errSmartNoCandidate
	}
	if len(proxies) > maxSelected {
		proxies = proxies[:maxSelected]
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, C.DefaultUDPTimeout)
		defer cancel()
	}

	winner := plan.pinnedProxy()
	var failedPin bool
	result := s.dialUDPCandidates(ctx, proxies, *metadata, func(attempt smartUDPDialResult) {
		if ctx.Err() == nil && !errors.Is(attempt.err, context.Canceled) {
			if plan.refresh || attempt.proxy == winner {
				failedPin = true
			}
			go s.recordConnectionStats(metadata.Clone(), attempt.proxy, attempt.connectTime, 0, 0, 0, 0, 0, 0, nil, nil, attempt.err)
		}
	})
	if result.err != nil {
		if !tunnel.ShouldStopRetry(result.err) {
			if failedPin {
				s.invalidatePin(plan.pin, plan.generation)
			}
			s.groupDialFailed(plan.proxies, result.err)
		}
		return nil, result.err
	}

	// Only the winning transport can publish its resolved address and pin.
	*metadata = result.metadata
	if !plan.keepPin && (winner != result.proxy || plan.refresh) {
		s.publishPin(plan.pin, plan.generation, plan.memberID(result.proxy), result.proxy, C.UDP, metadata.WildcardTarget)
	}
	s.onDialSuccess()
	return s.WrapPacketConnWithMetric(result.pc, result.proxy, metadata, result.connectTime), nil
}

type smartUDPDialResult struct {
	index       int
	proxy       C.Proxy
	pc          C.PacketConn
	metadata    C.Metadata
	connectTime int64
	err         error
}

func (s *Smart) dialUDPCandidates(ctx context.Context, proxies []C.Proxy, metadata C.Metadata, recordFailure func(smartUDPDialResult)) smartUDPDialResult {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	attempts := len(proxies)
	var ticker *time.Ticker
	var nextFallback <-chan time.Time
	var delay time.Duration
	if len(proxies) == 1 {
		attempts = maxRetries
	} else {
		deadline, _ := ctx.Deadline()
		budget := time.Until(deadline)
		if budget > C.DefaultUDPTimeout {
			budget = C.DefaultUDPTimeout
		}
		// Stagger starts across the budget. A pending attempt keeps its own
		// deadline when the next candidate starts.
		delay = budget / time.Duration(len(proxies))
		if delay < time.Millisecond {
			delay = time.Millisecond
		}
		ticker = time.NewTicker(delay)
		defer ticker.Stop()
		nextFallback = ticker.C
	}

	results := make(chan smartUDPDialResult)
	started, pending := 0, 0
	start := func() {
		index := started
		proxy := proxies[index%len(proxies)]
		started++
		pending++
		if started == attempts {
			nextFallback = nil
		} else if ticker != nil {
			ticker.Reset(delay)
		}
		go s.dialUDPCandidate(ctx, index, proxy, metadata, results)
	}

	lastFailure := smartUDPDialResult{index: -1}
	var stop smartUDPDialResult
	completed := make([]bool, attempts)
	firstPending := 0
	for {
		if stop.err != nil && firstPending >= stop.index {
			return stop
		}
		if err := ctx.Err(); err != nil {
			return smartUDPDialResult{err: err}
		}
		if pending == 0 {
			if started == attempts {
				return lastFailure
			}
			start()
		}

		select {
		case <-ctx.Done():
			return smartUDPDialResult{err: ctx.Err()}
		case <-nextFallback:
			start()
		case result := <-results:
			pending--
			completed[result.index] = true
			for firstPending < started && completed[firstPending] {
				firstPending++
			}

			if (stop.err != nil && result.index > stop.index) || ctx.Err() != nil {
				if result.pc != nil {
					go result.pc.Close()
				}
				continue
			}
			if result.err == nil {
				return result
			}
			if tunnel.ShouldStopRetry(result.err) {
				// Keep earlier attempts eligible after a fallback's terminal
				// error, and stop scheduling lower-priority candidates.
				stop = result
				nextFallback = nil
				continue
			}
			recordFailure(result)
			if result.index > lastFailure.index {
				lastFailure = result
			}
		}
	}
}

func (s *Smart) dialUDPCandidate(ctx context.Context, index int, proxy C.Proxy, metadata C.Metadata, results chan<- smartUDPDialResult) {
	dialCtx, cancel := context.WithTimeout(ctx, C.DefaultUDPTimeout)
	dialCtx = context.WithValue(dialCtx, udpDialTimeoutKey{}, func(metadata *C.Metadata) time.Duration {
		return s.dialTimeout(metadata, proxy, C.DefaultUDPTimeout)
	})
	start := time.Now()
	pc, err := listenPacketThroughGroup(dialCtx, proxy, &metadata)
	if err == nil {
		err = dialCtx.Err()
	}
	cancel()
	if err != nil && pc != nil {
		go pc.Close()
		pc = nil
	}
	result := smartUDPDialResult{
		index: index, proxy: proxy, pc: pc, metadata: metadata,
		connectTime: time.Since(start).Milliseconds(), err: err,
	}
	select {
	case results <- result:
	case <-ctx.Done():
		// This worker owns the packet connection until the coordinator
		// receives the result.
		if pc != nil {
			_ = pc.Close()
		}
	}
}
