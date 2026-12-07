package outboundgroup

import (
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/require"
)

func TestSmartVlessUDPDialTimeoutWithShortHistory(t *testing.T) {
	for _, test := range []struct {
		transport string
		wantUDP   time.Duration
	}{
		{transport: "grpc", wantUDP: C.DefaultUDPTimeout},
		{transport: "tcp", wantUDP: 110 * time.Millisecond},
	} {
		t.Run(test.transport, func(t *testing.T) {
			proxy, err := adapter.ParseProxy(map[string]any{
				"name": "local-test", "type": "vless", "server": "127.0.0.1", "port": 9, "udp": true,
				"uuid": "df360ffa-2b12-4754-87c4-d3a6c45ffe44", "network": test.transport,
			})
			require.NoError(t, err)
			t.Cleanup(func() { _ = proxy.Close() })
			group := newLifecycleSmart(t, proxy)
			metadata := lifecycleDestination(8952)
			metadata.SmartTarget = lifecycleRule
			key := smart.FormatDBKey(smart.KeyTypeStats, group.configName, group.Name(), metadata.SmartTarget, proxy.Name())
			group.store.GetOrCreateAtomicRecord(key, group.Name(), group.configName, metadata.SmartTarget, proxy.Name()).SetConnectTime(22)
			metadata.NetWork = C.UDP
			require.Equal(t, test.wantUDP, group.dialTimeout(metadata, proxy, C.DefaultUDPTimeout))
			metadata.NetWork = C.TCP
			require.Equal(t, 110*time.Millisecond, group.dialTimeout(metadata, proxy, C.DefaultTCPTimeout))
		})
	}
}
