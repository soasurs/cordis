package server

import (
	"errors"
	"io"
	"sync"
	"sync/atomic"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"

	sessionv1 "github.com/soasurs/cordis/gen/session/v1"
	"github.com/soasurs/cordis/pkg/observability"
)

const defaultSessionPoolSize = 4

type sessionPoolEntry struct {
	clients []sessionv1.SessionServiceClient
	closers []io.Closer
	next    atomic.Uint64
}

type sessionClientPool struct {
	poolSize int
	dial     func(address string) (sessionv1.SessionServiceClient, io.Closer, error)

	mu      sync.RWMutex
	entries map[string]*sessionPoolEntry
	closed  bool
}

func newSessionClientPool(
	poolSize int,
	dial func(address string) (sessionv1.SessionServiceClient, io.Closer, error),
) *sessionClientPool {
	if poolSize <= 0 {
		poolSize = defaultSessionPoolSize
	}
	if dial == nil {
		dial = defaultSessionDial
	}
	return &sessionClientPool{
		poolSize: poolSize,
		dial:     dial,
		entries:  make(map[string]*sessionPoolEntry),
	}
}

func newSessionDialer(creds credentials.TransportCredentials) func(address string) (sessionv1.SessionServiceClient, io.Closer, error) {
	if creds == nil {
		creds = insecure.NewCredentials()
	}
	return func(address string) (sessionv1.SessionServiceClient, io.Closer, error) {
		conn, err := grpc.NewClient(
			address,
			grpc.WithTransportCredentials(creds),
			grpc.WithStatsHandler(otelgrpc.NewClientHandler(otelgrpc.WithFilter(
				observability.ExcludeGRPCMethods(sessionv1.SessionService_Connect_FullMethodName),
			))),
		)
		if err != nil {
			return nil, nil, err
		}
		return sessionv1.NewSessionServiceClient(conn), conn, nil
	}
}

func defaultSessionDial(address string) (sessionv1.SessionServiceClient, io.Closer, error) {
	return newSessionDialer(insecure.NewCredentials())(address)
}

func (p *sessionClientPool) Client(address string) (sessionv1.SessionServiceClient, error) {
	if address == "" {
		return nil, errors.New("session address is required")
	}

	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return nil, errors.New("session client pool is closed")
	}
	entry := p.entries[address]
	p.mu.RUnlock()

	if entry == nil {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return nil, errors.New("session client pool is closed")
		}
		entry = p.entries[address]
		if entry == nil {
			entry = &sessionPoolEntry{
				clients: make([]sessionv1.SessionServiceClient, 0, p.poolSize),
				closers: make([]io.Closer, 0, p.poolSize),
			}
			for range p.poolSize {
				client, closer, err := p.dial(address)
				if err != nil {
					for _, c := range entry.closers {
						_ = c.Close()
					}
					p.mu.Unlock()
					return nil, err
				}
				entry.clients = append(entry.clients, client)
				if closer != nil {
					entry.closers = append(entry.closers, closer)
				}
			}
			p.entries[address] = entry
		}
		p.mu.Unlock()
	}

	idx := entry.next.Add(1) - 1
	return entry.clients[idx%uint64(len(entry.clients))], nil
}

func (p *sessionClientPool) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	var errs []error
	for address, entry := range p.entries {
		for _, closer := range entry.closers {
			if err := closer.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		delete(p.entries, address)
	}
	return errors.Join(errs...)
}
