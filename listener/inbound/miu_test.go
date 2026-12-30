package inbound_test

import (
	"context"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/listener/inbound"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInboundMiuUDP(t *testing.T) {
	in, err := inbound.NewMiu(&inbound.MiuOption{
		BaseOption:  inbound.BaseOption{NameStr: "miu-udp", Listen: "127.0.0.1", Port: "0"},
		Users:       map[string]string{"test": userUUID},
		Certificate: tlsCertificate, PrivateKey: tlsPrivateKey,
	})
	require.NoError(t, err)
	tunnel := &TestTunnel{HandleUDPPacketFn: func(p C.UDPPacket, m *C.Metadata) {
		defer p.Drop()
		assert.Equal(t, C.MIU, m.Type)
		assert.Equal(t, "test", m.InUser)
		assert.Equal(t, "miu-udp", m.InName)
		assert.True(t, m.SrcIP.IsLoopback())
		assert.True(t, m.InIP.IsLoopback())
		_, err := p.WriteBack(p.Data(), m.UDPAddr())
		assert.NoError(t, err)
	}}
	require.NoError(t, in.Listen(tunnel))
	defer in.Close()
	addr := netip.MustParseAddrPort(in.Address())
	out, err := outbound.NewMiu(outbound.MiuOption{
		Name: "miu", Server: addr.Addr().String(), Port: int(addr.Port()),
		PSK: userUUID, Fingerprint: tlsFingerprint, UDP: true,
	})
	require.NoError(t, err)
	defer out.Close()
	dst := &C.Metadata{NetWork: C.UDP, DstIP: netip.MustParseAddr("192.0.2.1"), DstPort: 53}
	pc, err := out.ListenPacketContext(context.Background(), dst)
	require.NoError(t, err)
	defer pc.Close()
	require.NoError(t, pc.SetDeadline(time.Now().Add(5*time.Second)))
	for _, port := range []uint16{53, 443} {
		dst.DstPort = port
		_, err = pc.WriteTo([]byte("echo"), dst.UDPAddr())
		require.NoError(t, err)
		var buf [16]byte
		n, from, err := pc.ReadFrom(buf[:])
		require.NoError(t, err)
		require.Equal(t, dst.RemoteAddress(), from.String())
		require.Equal(t, "echo", string(buf[:n]))
	}
}

func testInboundMiu(t *testing.T, inboundOptions inbound.MiuOption, outboundOptions outbound.MiuOption) {
	t.Parallel()
	inboundOptions.BaseOption = inbound.BaseOption{
		NameStr: "miu_inbound",
		Listen:  "127.0.0.1",
		Port:    "0",
	}
	inboundOptions.Users = map[string]string{"test": userUUID}
	in, err := inbound.NewMiu(&inboundOptions)
	if !assert.NoError(t, err) {
		return
	}

	tunnel := NewHttpTestTunnel()
	defer tunnel.Close()

	err = in.Listen(tunnel)
	if !assert.NoError(t, err) {
		return
	}
	defer in.Close()

	addrPort, err := netip.ParseAddrPort(in.Address())
	if !assert.NoError(t, err) {
		return
	}

	outboundOptions.Name = "miu_outbound"
	outboundOptions.Server = addrPort.Addr().String()
	outboundOptions.Port = int(addrPort.Port())
	outboundOptions.PSK = userUUID
	outboundOptions.DialerForAPI = tunnel.NewDialer()
	outboundOptions.TunnelForAPI = tunnel

	out, err := outbound.NewMiu(outboundOptions)
	if !assert.NoError(t, err) {
		return
	}
	defer out.Close()

	tunnel.DoTest(t, out)
}

func testInboundMiuUTLS(t *testing.T, inboundOptions inbound.MiuOption, outboundOptions outbound.MiuOption) {
	t.Parallel()
	t.Run("Conn", func(t *testing.T) {
		inboundOptions, outboundOptions := inboundOptions, outboundOptions // don't modify outside options value
		testInboundMiu(t, inboundOptions, outboundOptions)
	})
	t.Run("UConn", func(t *testing.T) {
		inboundOptions, outboundOptions := inboundOptions, outboundOptions // don't modify outside options value
		outboundOptions.ClientFingerprint = "chrome"
		testInboundMiu(t, inboundOptions, outboundOptions)
	})
}

func TestInboundMiu_TLS(t *testing.T) {
	inboundOptions := inbound.MiuOption{
		Certificate: tlsCertificate,
		PrivateKey:  tlsPrivateKey,
	}
	outboundOptions := outbound.MiuOption{
		Fingerprint: tlsFingerprint,
	}
	testInboundMiuUTLS(t, inboundOptions, outboundOptions)
	t.Run("ECH", func(t *testing.T) {
		inboundOptions := inboundOptions
		outboundOptions := outboundOptions
		inboundOptions.EchKey = echKeyPem
		outboundOptions.ECHOpts = outbound.ECHOptions{
			Enable: true,
			Config: echConfigBase64,
		}
		testInboundMiuUTLS(t, inboundOptions, outboundOptions)
	})
	t.Run("mTLS", func(t *testing.T) {
		inboundOptions := inboundOptions
		outboundOptions := outboundOptions
		inboundOptions.ClientAuthCert = tlsAuthCertificate
		outboundOptions.Certificate = tlsAuthCertificate
		outboundOptions.PrivateKey = tlsAuthPrivateKey
		testInboundMiuUTLS(t, inboundOptions, outboundOptions)
	})
	t.Run("mTLS+ECH", func(t *testing.T) {
		inboundOptions := inboundOptions
		outboundOptions := outboundOptions
		inboundOptions.ClientAuthCert = tlsAuthCertificate
		outboundOptions.Certificate = tlsAuthCertificate
		outboundOptions.PrivateKey = tlsAuthPrivateKey
		inboundOptions.EchKey = echKeyPem
		outboundOptions.ECHOpts = outbound.ECHOptions{
			Enable: true,
			Config: echConfigBase64,
		}
		testInboundMiuUTLS(t, inboundOptions, outboundOptions)
	})
}

func TestInboundMiu_Reality(t *testing.T) {
	inboundOptions := inbound.MiuOption{
		RealityConfig: inbound.RealityConfig{
			Dest:        net.JoinHostPort(realityDest, "443"),
			PrivateKey:  realityPrivateKey,
			ShortID:     []string{realityShortid},
			ServerNames: []string{realityDest},
		},
	}
	outboundOptions := outbound.MiuOption{
		SNI: realityDest,
		RealityOpts: outbound.RealityOptions{
			PublicKey: realityPublickey,
			ShortID:   realityShortid,
		},
		ClientFingerprint: "chrome",
	}
	testInboundMiu(t, inboundOptions, outboundOptions)
}
