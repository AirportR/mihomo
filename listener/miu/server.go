package miu

import (
	"context"
	"errors"
	"net"
	"strings"

	"github.com/metacubex/mihomo/adapter/inbound"
	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/component/ca"
	"github.com/metacubex/mihomo/component/ech"
	C "github.com/metacubex/mihomo/constant"
	LC "github.com/metacubex/mihomo/listener/config"
	"github.com/metacubex/mihomo/listener/inner"
	"github.com/metacubex/mihomo/listener/reality"
	"github.com/metacubex/mihomo/ntp"
	"github.com/metacubex/mihomo/transport/miu"

	"github.com/metacubex/sing/common"
	"github.com/metacubex/tls"
)

type Listener struct {
	config    LC.MiuServer
	listeners []net.Listener
	server    *miu.Server
}

func New(config LC.MiuServer, lc C.InboundListenConfig, tunnel C.Tunnel, additions ...inbound.Addition) (sl *Listener, err error) {
	if len(additions) == 0 {
		additions = []inbound.Addition{
			inbound.WithInName("DEFAULT-MIU"),
			inbound.WithSpecialRules(""),
		}
	}

	// Miu shapes the TLS records it writes: the outer layer is TLS 1.3 with records of exactly the
	// lengths asked for.
	tlsConfig := &tls.Config{Time: ntp.Now, MinVersion: tls.VersionTLS13, DynamicRecordSizingDisabled: true}
	if config.Certificate != "" && config.PrivateKey != "" {
		certLoader, err := ca.NewTLSKeyPairLoader(config.Certificate, config.PrivateKey)
		if err != nil {
			return nil, err
		}
		tlsConfig.GetCertificate = func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			return certLoader()
		}
		// Offer what the fallback web server speaks: the connections that are not clients go to it.
		tlsConfig.NextProtos = config.ALPN
		if len(tlsConfig.NextProtos) == 0 {
			tlsConfig.NextProtos = []string{"http/1.1"}
		}

		if config.EchKey != "" {
			err = ech.LoadECHKey(config.EchKey, tlsConfig)
			if err != nil {
				return nil, err
			}
		}
	}
	tlsConfig.ClientAuth = ca.ClientAuthTypeFromString(config.ClientAuthType)
	if len(config.ClientAuthCert) > 0 {
		if tlsConfig.ClientAuth == tls.NoClientCert {
			tlsConfig.ClientAuth = tls.RequireAndVerifyClientCert
		}
	}
	if tlsConfig.ClientAuth == tls.VerifyClientCertIfGiven || tlsConfig.ClientAuth == tls.RequireAndVerifyClientCert {
		pool, err := ca.LoadCertificates(config.ClientAuthCert)
		if err != nil {
			return nil, err
		}
		tlsConfig.ClientCAs = pool
	}
	if tlsConfig.ClientAuth != tls.NoClientCert && tlsConfig.GetCertificate == nil {
		return nil, errors.New("client-auth requires certificate")
	}
	var realityBuilder *reality.Builder
	if config.RealityConfig.PrivateKey != "" {
		if tlsConfig.GetCertificate != nil {
			return nil, errors.New("security modes are mutually exclusive: certificate, reality")
		}
		realityBuilder, err = config.RealityConfig.Build(tunnel)
		if err != nil {
			return nil, err
		}
	} else if tlsConfig.GetCertificate == nil {
		return nil, errors.New("disallow using Miu without certificates/reality config")
	}

	rawMode, err := miu.ParseRawMode(config.RawMode)
	if err != nil {
		return nil, err
	}
	users := make([]miu.User, 0, len(config.Users))
	for name, psk := range config.Users {
		users = append(users, miu.User{Name: name, PSK: psk})
	}
	sessionAdditions := func(ctx context.Context) []inbound.Addition {
		session := miu.SessionFromContext(ctx)
		return append(additions[:len(additions):len(additions)], inbound.WithInUser(session.User),
			inbound.WithSrcAddr(session.Remote), inbound.WithInAddr(session.Local))
	}
	server, err := miu.NewServer(miu.ServerConfig{
		Users:    users,
		RawMode:  rawMode,
		Fallback: config.Fallback,
		Dial: func(ctx context.Context, _, address string) (net.Conn, error) {
			metadata := &C.Metadata{NetWork: C.TCP, Type: C.MIU, RawSrcAddr: miu.SessionFromContext(ctx).Remote}
			if err := metadata.SetRemoteAddress(address); err != nil {
				return nil, err
			}
			inbound.ApplyAdditions(metadata, sessionAdditions(ctx)...)
			client, target := N.Pipe()
			go tunnel.HandleTCPConn(target, metadata)
			return client, nil
		},
		ListenPacket: func(ctx context.Context) (net.PacketConn, error) {
			return inner.NewPacketConn(tunnel, "udp", C.MIU, sessionAdditions(ctx)...), nil
		},
	})
	if err != nil {
		return nil, err
	}

	sl = &Listener{
		config: config,
		server: server,
	}

	for _, addr := range strings.Split(config.Listen, ",") {
		addr := addr

		//TCP
		l, err := lc.Listen(context.Background(), "tcp", addr)
		if err != nil {
			_ = sl.Close()
			return nil, err
		}
		if realityBuilder != nil {
			l = realityBuilder.NewListener(l)
		} else {
			l = tls.NewListener(l, tlsConfig)
		}
		sl.listeners = append(sl.listeners, l)

		go func() {
			for {
				c, err := l.Accept()
				if err != nil {
					if errors.Is(err, net.ErrClosed) {
						break
					}
					continue
				}
				if realityBuilder != nil {
					// Miu needs the original TLS connection for channel binding.
					conn, ok := common.Cast[*reality.Conn](c)
					if !ok {
						_ = c.Close()
						continue
					}
					c = conn
				}
				go sl.server.Serve(context.Background(), c)
			}
		}()
	}

	return sl, nil
}

func (l *Listener) Close() error {
	var retErr error
	for _, lis := range l.listeners {
		err := lis.Close()
		if err != nil {
			retErr = err
		}
	}
	return retErr
}

func (l *Listener) Config() string {
	return l.config.String()
}

func (l *Listener) AddrList() (addrList []net.Addr) {
	for _, lis := range l.listeners {
		addrList = append(addrList, lis.Addr())
	}
	return
}
