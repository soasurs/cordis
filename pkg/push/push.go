package push

import (
	"context"
	"errors"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Platform identifies a push notification transport.
type Platform int16

const (
	PlatformAPNS    Platform = 1
	PlatformFCM     Platform = 2
	PlatformWebPush Platform = 3
)

// String returns the canonical metric and log label for the platform.
func (p Platform) String() string {
	switch p {
	case PlatformAPNS:
		return "apns"
	case PlatformFCM:
		return "fcm"
	case PlatformWebPush:
		return "web_push"
	default:
		return "unknown"
	}
}

// DeviceToken holds the transport-specific registration details for one device.
type DeviceToken struct {
	ID              int64
	UserID          int64
	DeviceID        string
	Platform        Platform
	Token           string
	WebPushEndpoint string
	WebPushP256DH   string
	WebPushAuth     string
	AppID           string
}

// Notification describes one offline message alert to deliver to a device.
type Notification struct {
	Title     string
	Body      string
	ChannelID int64
	GuildID   int64
	MessageID int64
	Badge     int
	Data      map[string]string
}

// ErrInvalidToken indicates that the remote push service permanently rejected
// the token or subscription and it should be pruned from storage.
var ErrInvalidToken = errors.New("push: invalid or unregistered device token")

// Provider delivers a single notification to a specific push transport.
type Provider interface {
	Send(ctx context.Context, token DeviceToken, notif Notification) error
}

var (
	metricsOnce         sync.Once
	pushDeliveriesTotal *prometheus.CounterVec
	pushTokensPruned    *prometheus.CounterVec
)

func initMetrics() {
	metricsOnce.Do(func() {
		pushDeliveriesTotal = promauto.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "cordis",
				Subsystem: "push",
				Name:      "deliveries_total",
				Help:      "Offline push notification delivery attempts by platform and result.",
			},
			[]string{"platform", "result"},
		)
		pushTokensPruned = promauto.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "cordis",
				Subsystem: "push",
				Name:      "tokens_pruned_total",
				Help:      "Device push tokens pruned after permanent provider rejection.",
			},
			[]string{"platform"},
		)
	})
}

// Router dispatches notifications to configured platform providers and records
// delivery metrics.
type Router struct {
	providers map[Platform]Provider
}

// NewRouter constructs a Router with the provided platform handlers.
func NewRouter(providers map[Platform]Provider) *Router {
	initMetrics()
	copied := make(map[Platform]Provider, len(providers))
	for platform, provider := range providers {
		if provider != nil {
			copied[platform] = provider
		}
	}
	return &Router{providers: copied}
}

// HasProvider reports whether a provider is configured for platform.
func (r *Router) HasProvider(platform Platform) bool {
	if r == nil {
		return false
	}
	_, ok := r.providers[platform]
	return ok
}

// Send dispatches notif to the provider registered for token.Platform.
// Missing providers are treated as non-fatal and recorded under result="unconfigured".
func (r *Router) Send(ctx context.Context, token DeviceToken, notif Notification) error {
	initMetrics()
	platformLabel := token.Platform.String()
	if r == nil {
		pushDeliveriesTotal.WithLabelValues(platformLabel, "unconfigured").Inc()
		return nil
	}
	provider, ok := r.providers[token.Platform]
	if !ok {
		pushDeliveriesTotal.WithLabelValues(platformLabel, "unconfigured").Inc()
		return nil
	}
	err := provider.Send(ctx, token, notif)
	switch {
	case err == nil:
		pushDeliveriesTotal.WithLabelValues(platformLabel, "success").Inc()
	case errors.Is(err, ErrInvalidToken):
		pushDeliveriesTotal.WithLabelValues(platformLabel, "invalid_token").Inc()
	default:
		pushDeliveriesTotal.WithLabelValues(platformLabel, "error").Inc()
	}
	return err
}

// RecordPruned increments the pruned-token counter for platform.
func (r *Router) RecordPruned(platform Platform) {
	initMetrics()
	pushTokensPruned.WithLabelValues(platform.String()).Inc()
}
