package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"google.golang.org/grpc"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"

	"github.com/soasurs/cordis/pkg/grpctls"
)

func main() {
	address := flag.String("addr", "127.0.0.1:3000", "gRPC server address")
	service := flag.String("service", "readiness", "gRPC health service name")
	timeout := flag.Duration("timeout", 3*time.Second, "health check timeout")
	tlsEnabled := flag.Bool("tls", false, "enable TLS/mTLS for health check")
	tlsCA := flag.String("tls-ca", "", "CA certificate path")
	tlsCert := flag.String("tls-cert", "", "client certificate path")
	tlsKey := flag.String("tls-key", "", "client key path")
	tlsServerName := flag.String("tls-server-name", "", "expected server TLS name")
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	creds, err := (grpctls.Config{
		Enabled:    *tlsEnabled,
		CAFile:     *tlsCA,
		CertFile:   *tlsCert,
		KeyFile:    *tlsKey,
		ServerName: *tlsServerName,
	}).ClientTransportCredentials()
	if err != nil {
		fail(err)
	}
	conn, err := grpc.NewClient(*address, grpc.WithTransportCredentials(creds))
	if err != nil {
		fail(err)
	}
	defer conn.Close()

	response, err := healthv1.NewHealthClient(conn).Check(ctx, &healthv1.HealthCheckRequest{Service: *service})
	if err != nil {
		fail(err)
	}
	if response.GetStatus() != healthv1.HealthCheckResponse_SERVING {
		fail(fmt.Errorf("service status is %s", response.GetStatus()))
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}
