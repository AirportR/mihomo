//go:build go1.22

package convert_test

import (
	"testing"

	"github.com/metacubex/mihomo/adapter"
	. "github.com/metacubex/mihomo/common/convert"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConvertsV2Ray_xwan(t *testing.T) {
	proxies, err := ConvertsV2Ray([]byte("xwan://p%40ss@example.com:8443,20000-30000/?insecure=1&obfs=salamander&obfs-password=salt&sni=real.example.com&up=30&down=200#x"))
	require.NoError(t, err)
	require.Len(t, proxies, 1)
	assert.Equal(t, []map[string]any{{
		"name":             "x",
		"type":             "xwan",
		"server":           "example.com",
		"port":             "8443",
		"ports":            "8443,20000-30000",
		"sni":              "real.example.com",
		"obfs":             "salamander",
		"obfs-password":    "salt",
		"password":         "p@ss",
		"up":               "30",
		"down":             "200",
		"skip-cert-verify": true,
		"fingerprint":      "",
	}}, proxies)
	proxy, err := adapter.ParseProxy(proxies[0])
	require.NoError(t, err)
	defer proxy.Close()
	assert.Equal(t, "Xwan", proxy.Type().String())
}

func TestConvertsV2Ray_xwanIPv6(t *testing.T) {
	proxies, err := ConvertsV2Ray([]byte("xwan://p%252F+q@[2001:db8::1]:5000-6000/#x"))
	require.NoError(t, err)
	require.Len(t, proxies, 1)
	assert.Equal(t, "2001:db8::1", proxies[0]["server"])
	assert.Equal(t, "5000", proxies[0]["port"])
	assert.Equal(t, "5000-6000", proxies[0]["ports"])
	assert.Equal(t, "p%2F+q", proxies[0]["password"])
	proxy, err := adapter.ParseProxy(proxies[0])
	require.NoError(t, err)
	defer proxy.Close()
	assert.Equal(t, "Xwan", proxy.Type().String())
}
