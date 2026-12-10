package config

import (
	"crypto/tls"
	"crypto/x509"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/balancers"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestWithBalancer(t *testing.T) {
	balancer := balancers.PreferNearestDC(balancers.RandomChoice())
	cfg := New(WithBalancer(balancer))

	require.Equal(t, balancer.String(), cfg.Balancer().String())
}

func TestWithTracePreservesUnsetHooks(t *testing.T) {
	cfg := New(WithTrace(trace.Driver{
		OnConnInvoke: func(trace.DriverConnInvokeStartInfo) func(trace.DriverConnInvokeDoneInfo) { return nil },
	}))
	require.NotNil(t, cfg.Trace().OnConnInvoke)
	require.Nil(t, cfg.Trace().OnBalancerUpdate)
	require.Nil(t, cfg.Trace().OnConnAllow)
}

func TestWithCertificateAfterWithTLSConfig(t *testing.T) {
	cert := &x509.Certificate{Raw: []byte("test")}

	var cfg *Config
	require.NotPanics(t, func() {
		cfg = New(
			WithTLSConfig(&tls.Config{MinVersion: tls.VersionTLS13}),
			WithCertificate(cert),
		)
	})

	require.NotNil(t, cfg.TLSConfig().RootCAs)
	require.Equal(t, uint16(tls.VersionTLS13), cfg.TLSConfig().MinVersion)

	withoutCert := x509.NewCertPool()
	if systemPool, err := x509.SystemCertPool(); err == nil {
		withoutCert = systemPool
	}
	withCert := withoutCert.Clone()
	withCert.AddCert(cert)
	require.True(t, cfg.TLSConfig().RootCAs.Equal(withCert))
}
