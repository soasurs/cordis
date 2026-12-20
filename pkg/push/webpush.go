package push

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const (
	webPushDefaultTTLSeconds = 86400
	webPushVAPIDExpiry       = 12 * time.Hour
)

// WebPushConfig configures the RFC 8292 VAPID Web Push provider.
type WebPushConfig struct {
	Subject           string
	PrivateKey        string
	PrivateKeyPEM     string
	PrivateKeyPath    string
	TTLSeconds        int
	AllowInsecureHTTP bool
	HTTPClient        *http.Client
}

// WebPushProvider sends privacy-preserving empty-payload wake-up pushes using
// RFC 8030/8292 VAPID ES256 authentication.
type WebPushProvider struct {
	subject           string
	key               *ecdsa.PrivateKey
	publicKeyB64      string
	ttlSeconds        int
	allowInsecureHTTP bool
	client            *http.Client
	now               func() time.Time
}

// NewWebPushProvider validates cfg and returns a WebPushProvider.
func NewWebPushProvider(cfg WebPushConfig) (*WebPushProvider, error) {
	subject := strings.TrimSpace(cfg.Subject)
	if subject == "" {
		return nil, errors.New("push/webpush: subject is required")
	}
	key, err := parseWebPushKey(cfg)
	if err != nil {
		return nil, fmt.Errorf("push/webpush: %w", err)
	}
	ecdhKey, err := key.ECDH()
	if err != nil {
		return nil, fmt.Errorf("push/webpush: derive public key: %w", err)
	}
	ttl := cfg.TTLSeconds
	if ttl <= 0 {
		ttl = webPushDefaultTTLSeconds
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	return &WebPushProvider{
		subject:           subject,
		key:               key,
		publicKeyB64:      base64.RawURLEncoding.EncodeToString(ecdhKey.PublicKey().Bytes()),
		ttlSeconds:        ttl,
		allowInsecureHTTP: cfg.AllowInsecureHTTP,
		client:            client,
		now:               time.Now,
	}, nil
}

// Send sends a VAPID-signed wake-up POST to token.WebPushEndpoint without
// transmitting plaintext notification bodies to third-party push gateways.
func (p *WebPushProvider) Send(ctx context.Context, token DeviceToken, _ Notification) error {
	endpoint := strings.TrimSpace(token.WebPushEndpoint)
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Host == "" {
		return fmt.Errorf("%w: invalid web push endpoint", ErrInvalidToken)
	}
	if parsed.Scheme != "https" && (!p.allowInsecureHTTP || parsed.Scheme != "http") {
		return fmt.Errorf("%w: web push endpoint must use https", ErrInvalidToken)
	}

	audience := parsed.Scheme + "://" + parsed.Host
	now := p.now()
	vapidJWT, err := jwt.NewWithClaims(jwt.SigningMethodES256, jwt.MapClaims{
		"aud": audience,
		"exp": now.Add(webPushVAPIDExpiry).Unix(),
		"sub": p.subject,
	}).SignedString(p.key)
	if err != nil {
		return fmt.Errorf("push/webpush: sign vapid jwt: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
	if err != nil {
		return fmt.Errorf("push/webpush: build request: %w", err)
	}
	req.Header.Set("Authorization", fmt.Sprintf("vapid t=%s, k=%s", vapidJWT, p.publicKeyB64))
	req.Header.Set("TTL", strconv.Itoa(p.ttlSeconds))
	req.Header.Set("Urgency", "normal")

	resp, err := p.client.Do(req)
	if err != nil {
		return fmt.Errorf("push/webpush: send request: %w", err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBodyBytes))
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone {
		return fmt.Errorf("%w: web push status %d", ErrInvalidToken, resp.StatusCode)
	}
	return fmt.Errorf("push/webpush: status %d", resp.StatusCode)
}

func parseWebPushKey(cfg WebPushConfig) (*ecdsa.PrivateKey, error) {
	if rawB64 := strings.TrimSpace(cfg.PrivateKey); rawB64 != "" {
		raw, err := base64.RawURLEncoding.DecodeString(rawB64)
		if err != nil {
			raw, err = base64.StdEncoding.DecodeString(rawB64)
			if err != nil {
				return nil, fmt.Errorf("decode raw VAPID private key: %w", err)
			}
		}
		key, err := ecdsa.ParseRawPrivateKey(elliptic.P256(), raw)
		if err != nil {
			return nil, fmt.Errorf("parse raw VAPID private key: %w", err)
		}
		return key, nil
	}
	return parseECDSAPrivateKey(cfg.PrivateKeyPEM, cfg.PrivateKeyPath)
}
