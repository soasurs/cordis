// Package grpctls provides optional TLS 1.3 mutual TLS (mTLS) configuration
// with mtime-based certificate hot reloading for internal gRPC servers,
// clients, and health checks.
package grpctls

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// Config configures optional TLS / mTLS for gRPC servers and clients.
type Config struct {
	Enabled           bool   `json:",default=false"`
	CertFile          string `json:",optional"`
	KeyFile           string `json:",optional"`
	CAFile            string `json:",optional"`
	ServerName        string `json:",optional"`
	RequireClientCert bool   `json:",default=true"`
}

// Validate checks that required certificate files are configured and readable
// when TLS is enabled.
func (c Config) Validate() error {
	if !c.Enabled {
		return nil
	}
	if c.CertFile == "" {
		return errors.New("grpctls: certFile is required when enabled")
	}
	if c.KeyFile == "" {
		return errors.New("grpctls: keyFile is required when enabled")
	}
	if c.RequireClientCert && c.CAFile == "" {
		return errors.New("grpctls: caFile is required when requireClientCert is true")
	}
	if _, err := newCertReloader(c.CertFile, c.KeyFile); err != nil {
		return err
	}
	if c.CAFile != "" {
		if _, err := loadCAPool(c.CAFile); err != nil {
			return err
		}
	}
	return nil
}

// ServerTLSConfig builds a TLS 1.3 server config with certificate hot reload.
// Returns nil when TLS is disabled.
func (c Config) ServerTLSConfig() (*tls.Config, error) {
	if !c.Enabled {
		return nil, nil
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	reloader, err := newCertReloader(c.CertFile, c.KeyFile)
	if err != nil {
		return nil, err
	}
	tlsCfg := &tls.Config{
		MinVersion:     tls.VersionTLS13,
		GetCertificate: reloader.getCertificate,
		ClientAuth:     tls.NoClientCert,
	}
	if c.RequireClientCert {
		pool, err := loadCAPool(c.CAFile)
		if err != nil {
			return nil, err
		}
		tlsCfg.ClientAuth = tls.RequireAndVerifyClientCert
		tlsCfg.ClientCAs = pool
	}
	return tlsCfg, nil
}

// ClientTLSConfig builds a TLS 1.3 client config with certificate hot reload.
// Returns nil when TLS is disabled.
func (c Config) ClientTLSConfig() (*tls.Config, error) {
	if !c.Enabled {
		return nil, nil
	}
	if c.CAFile == "" {
		return nil, errors.New("grpctls: caFile is required for client TLS")
	}
	pool, err := loadCAPool(c.CAFile)
	if err != nil {
		return nil, err
	}
	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS13,
		RootCAs:    pool,
		ServerName: c.ServerName,
	}
	if c.CertFile != "" || c.KeyFile != "" {
		if c.CertFile == "" || c.KeyFile == "" {
			return nil, errors.New("grpctls: certFile and keyFile must be set together")
		}
		reloader, err := newCertReloader(c.CertFile, c.KeyFile)
		if err != nil {
			return nil, err
		}
		tlsCfg.GetClientCertificate = reloader.getClientCertificate
	}
	return tlsCfg, nil
}

// ServerOption returns a grpc.ServerOption enabling TLS/mTLS, or nil when disabled.
func (c Config) ServerOption() (grpc.ServerOption, error) {
	tlsCfg, err := c.ServerTLSConfig()
	if err != nil || tlsCfg == nil {
		return nil, err
	}
	return grpc.Creds(credentials.NewTLS(tlsCfg)), nil
}

// ClientTransportCredentials returns TLS credentials when enabled or insecure
// credentials when disabled.
func (c Config) ClientTransportCredentials() (credentials.TransportCredentials, error) {
	tlsCfg, err := c.ClientTLSConfig()
	if err != nil {
		return nil, err
	}
	if tlsCfg == nil {
		return insecure.NewCredentials(), nil
	}
	return credentials.NewTLS(tlsCfg), nil
}

// ZRPCDialOptions returns zrpc client dial options configuring TLS/mTLS when
// enabled, or nil when disabled.
func (c Config) ZRPCDialOptions() ([]zrpc.ClientOption, error) {
	if !c.Enabled {
		return nil, nil
	}
	creds, err := c.ClientTransportCredentials()
	if err != nil {
		return nil, err
	}
	return []zrpc.ClientOption{zrpc.WithTransportCredentials(creds)}, nil
}

func loadCAPool(path string) (*x509.CertPool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("grpctls: read CA file %q: %w", path, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(data) {
		return nil, fmt.Errorf("grpctls: parse CA file %q: no valid certificates found", path)
	}
	return pool, nil
}

type certReloader struct {
	certFile string
	keyFile  string

	mu          sync.RWMutex
	cert        *tls.Certificate
	certModTime time.Time
	keyModTime  time.Time
}

func newCertReloader(certFile, keyFile string) (*certReloader, error) {
	r := &certReloader{certFile: certFile, keyFile: keyFile}
	if _, err := r.loadOrReload(true); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *certReloader) getCertificate(_ *tls.ClientHelloInfo) (*tls.Certificate, error) {
	return r.loadOrReload(false)
}

func (r *certReloader) getClientCertificate(_ *tls.CertificateRequestInfo) (*tls.Certificate, error) {
	return r.loadOrReload(false)
}

func (r *certReloader) loadOrReload(force bool) (*tls.Certificate, error) {
	certInfo, err := os.Stat(r.certFile)
	if err != nil {
		return nil, fmt.Errorf("grpctls: stat cert file %q: %w", r.certFile, err)
	}
	keyInfo, err := os.Stat(r.keyFile)
	if err != nil {
		return nil, fmt.Errorf("grpctls: stat key file %q: %w", r.keyFile, err)
	}

	if !force {
		r.mu.RLock()
		unchanged := r.cert != nil &&
			certInfo.ModTime().Equal(r.certModTime) &&
			keyInfo.ModTime().Equal(r.keyModTime)
		cached := r.cert
		r.mu.RUnlock()
		if unchanged {
			return cached, nil
		}
	}

	pair, err := tls.LoadX509KeyPair(r.certFile, r.keyFile)
	if err != nil {
		return nil, fmt.Errorf("grpctls: load key pair (%q, %q): %w", r.certFile, r.keyFile, err)
	}
	r.mu.Lock()
	r.cert = &pair
	r.certModTime = certInfo.ModTime()
	r.keyModTime = keyInfo.ModTime()
	r.mu.Unlock()
	return &pair, nil
}
