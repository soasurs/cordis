package grpctls

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
)

type testCA struct {
	cert    *x509.Certificate
	key     *ecdsa.PrivateKey
	pemPath string
}

func generateTestCA(t *testing.T, dir, name string) testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	path := filepath.Join(dir, name+".pem")
	writePEM(t, path, "CERTIFICATE", der)
	return testCA{cert: cert, key: key, pemPath: path}
}

func issueCert(t *testing.T, ca testCA, dir, name string, serial int64, server bool) (certPath, keyPath string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
	}
	if server {
		tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		tmpl.DNSNames = []string{"localhost"}
		tmpl.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
	} else {
		tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)
	certPath = filepath.Join(dir, name+".crt")
	keyPath = filepath.Join(dir, name+".key")
	writePEM(t, certPath, "CERTIFICATE", der)
	writePEM(t, keyPath, "EC PRIVATE KEY", keyDER)
	return certPath, keyPath
}

func writePEM(t *testing.T, path, blockType string, data []byte) {
	t.Helper()
	encoded := pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: data})
	require.NoError(t, os.WriteFile(path, encoded, 0o600))
}

func TestMTLSHandshakeAndHotReload(t *testing.T) {
	dir := t.TempDir()
	ca := generateTestCA(t, dir, "ca")
	untrustedCA := generateTestCA(t, dir, "untrusted-ca")

	serverCert, serverKey := issueCert(t, ca, dir, "server", 2, true)
	clientCert, clientKey := issueCert(t, ca, dir, "client", 3, false)
	badClientCert, badClientKey := issueCert(t, untrustedCA, dir, "bad-client", 4, false)

	serverCfg := Config{
		Enabled:           true,
		CertFile:          serverCert,
		KeyFile:           serverKey,
		CAFile:            ca.pemPath,
		RequireClientCert: true,
	}
	opt, err := serverCfg.ServerOption()
	require.NoError(t, err)
	srv := grpc.NewServer(opt)
	hs := health.NewServer()
	hs.SetServingStatus("test", healthv1.HealthCheckResponse_SERVING)
	healthv1.RegisterHealthServer(srv, hs)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	checkHealth := func(credsConfig Config, plain bool) error {
		var dialOpt grpc.DialOption
		if plain {
			dialOpt = grpc.WithTransportCredentials(insecure.NewCredentials())
		} else {
			creds, cErr := credsConfig.ClientTransportCredentials()
			if cErr != nil {
				return cErr
			}
			dialOpt = grpc.WithTransportCredentials(creds)
		}
		conn, dErr := grpc.NewClient(lis.Addr().String(), dialOpt)
		if dErr != nil {
			return dErr
		}
		defer func() { _ = conn.Close() }()
		_, cErr := healthv1.NewHealthClient(conn).Check(t.Context(), &healthv1.HealthCheckRequest{Service: "test"})
		return cErr
	}

	// Valid mTLS succeeds.
	require.NoError(t, checkHealth(Config{
		Enabled:    true,
		CertFile:   clientCert,
		KeyFile:    clientKey,
		CAFile:     ca.pemPath,
		ServerName: "localhost",
	}, false))

	// Plaintext fails.
	require.Error(t, checkHealth(Config{}, true))

	// Missing client cert fails.
	require.Error(t, checkHealth(Config{
		Enabled:    true,
		CAFile:     ca.pemPath,
		ServerName: "localhost",
	}, false))

	// Untrusted client CA fails.
	require.Error(t, checkHealth(Config{
		Enabled:    true,
		CertFile:   badClientCert,
		KeyFile:    badClientKey,
		CAFile:     ca.pemPath,
		ServerName: "localhost",
	}, false))

	// Hot reload picks up replaced server cert/key with bumped mtime.
	reloadedCert, reloadedKey := issueCert(t, ca, dir, "server-new", 5, true)
	certBytes, err := os.ReadFile(reloadedCert)
	require.NoError(t, err)
	keyBytes, err := os.ReadFile(reloadedKey)
	require.NoError(t, err)
	future := time.Now().Add(2 * time.Second)
	require.NoError(t, os.WriteFile(serverCert, certBytes, 0o600))
	require.NoError(t, os.WriteFile(serverKey, keyBytes, 0o600))
	require.NoError(t, os.Chtimes(serverCert, future, future))
	require.NoError(t, os.Chtimes(serverKey, future, future))

	require.NoError(t, checkHealth(Config{
		Enabled:    true,
		CertFile:   clientCert,
		KeyFile:    clientKey,
		CAFile:     ca.pemPath,
		ServerName: "localhost",
	}, false))
}
