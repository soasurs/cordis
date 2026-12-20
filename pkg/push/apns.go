package push

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const (
	apnsProdBaseURL    = "https://api.push.apple.com"
	apnsSandboxBaseURL = "https://api.sandbox.push.apple.com"
	apnsTokenMaxAge    = 50 * time.Minute
	maxErrorBodyBytes  = 4096
)

// APNSConfig configures the Apple Push Notification service HTTP/2 provider.
type APNSConfig struct {
	TeamID         string
	KeyID          string
	BundleID       string
	PrivateKeyPEM  string
	PrivateKeyPath string
	Sandbox        bool
	BaseURL        string
	HTTPClient     *http.Client
}

// APNSProvider sends alert notifications via Apple's HTTP/2 APNs API using ES256 JWT auth.
type APNSProvider struct {
	teamID   string
	keyID    string
	bundleID string
	baseURL  string
	key      *ecdsa.PrivateKey
	client   *http.Client
	now      func() time.Time

	mu          sync.Mutex
	cachedToken string
	tokenIssued time.Time
}

// NewAPNSProvider validates cfg and returns an APNSProvider.
func NewAPNSProvider(cfg APNSConfig) (*APNSProvider, error) {
	if strings.TrimSpace(cfg.TeamID) == "" {
		return nil, errors.New("push/apns: team id is required")
	}
	if strings.TrimSpace(cfg.KeyID) == "" {
		return nil, errors.New("push/apns: key id is required")
	}
	if strings.TrimSpace(cfg.BundleID) == "" {
		return nil, errors.New("push/apns: bundle id is required")
	}
	key, err := parseECDSAPrivateKey(cfg.PrivateKeyPEM, cfg.PrivateKeyPath)
	if err != nil {
		return nil, fmt.Errorf("push/apns: %w", err)
	}
	baseURL := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if baseURL == "" {
		if cfg.Sandbox {
			baseURL = apnsSandboxBaseURL
		} else {
			baseURL = apnsProdBaseURL
		}
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	return &APNSProvider{
		teamID:   strings.TrimSpace(cfg.TeamID),
		keyID:    strings.TrimSpace(cfg.KeyID),
		bundleID: strings.TrimSpace(cfg.BundleID),
		baseURL:  baseURL,
		key:      key,
		client:   client,
		now:      time.Now,
	}, nil
}

// Send delivers notif to an APNs device token.
func (p *APNSProvider) Send(ctx context.Context, token DeviceToken, notif Notification) error {
	deviceToken := strings.TrimSpace(token.Token)
	if deviceToken == "" {
		return fmt.Errorf("%w: empty apns token", ErrInvalidToken)
	}
	authToken, err := p.bearerToken()
	if err != nil {
		return err
	}
	topic := strings.TrimSpace(token.AppID)
	if topic == "" {
		topic = p.bundleID
	}

	cordisData := make(map[string]string, len(notif.Data)+3)
	maps.Copy(cordisData, notif.Data)
	if notif.ChannelID > 0 {
		cordisData["channel_id"] = strconv.FormatInt(notif.ChannelID, 10)
	}
	if notif.GuildID > 0 {
		cordisData["guild_id"] = strconv.FormatInt(notif.GuildID, 10)
	}
	if notif.MessageID > 0 {
		cordisData["message_id"] = strconv.FormatInt(notif.MessageID, 10)
	}
	aps := map[string]any{
		"alert": map[string]string{
			"title": notif.Title,
			"body":  notif.Body,
		},
		"sound": "default",
	}
	if notif.Badge > 0 {
		aps["badge"] = notif.Badge
	}
	body, err := json.Marshal(map[string]any{
		"aps":    aps,
		"cordis": cordisData,
	})
	if err != nil {
		return fmt.Errorf("push/apns: marshal payload: %w", err)
	}

	endpoint := fmt.Sprintf("%s/3/device/%s", p.baseURL, url.PathEscape(deviceToken))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("push/apns: build request: %w", err)
	}
	req.Header.Set("authorization", "bearer "+authToken)
	req.Header.Set("apns-topic", topic)
	req.Header.Set("apns-push-type", "alert")
	req.Header.Set("content-type", "application/json")

	resp, err := p.client.Do(req)
	if err != nil {
		return fmt.Errorf("push/apns: send request: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
	var apnsErr struct {
		Reason string `json:"reason"`
	}
	_ = json.Unmarshal(raw, &apnsErr)
	if resp.StatusCode == http.StatusGone ||
		(resp.StatusCode == http.StatusBadRequest && isAPNSInvalidTokenReason(apnsErr.Reason)) {
		return fmt.Errorf("%w: apns status %d reason %q", ErrInvalidToken, resp.StatusCode, apnsErr.Reason)
	}
	return fmt.Errorf("push/apns: status %d reason %q", resp.StatusCode, apnsErr.Reason)
}

func (p *APNSProvider) bearerToken() (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.now()
	if p.cachedToken != "" && now.Sub(p.tokenIssued) < apnsTokenMaxAge {
		return p.cachedToken, nil
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodES256, jwt.MapClaims{
		"iss": p.teamID,
		"iat": now.Unix(),
	})
	tok.Header["kid"] = p.keyID
	signed, err := tok.SignedString(p.key)
	if err != nil {
		return "", fmt.Errorf("push/apns: sign jwt: %w", err)
	}
	p.cachedToken = signed
	p.tokenIssued = now
	return signed, nil
}

func isAPNSInvalidTokenReason(reason string) bool {
	switch reason {
	case "BadDeviceToken", "Unregistered", "DeviceTokenNotForTopic":
		return true
	default:
		return false
	}
}

func parseECDSAPrivateKey(pemText, path string) (*ecdsa.PrivateKey, error) {
	data, err := readPEMInput(pemText, path)
	if err != nil {
		return nil, err
	}
	block, _ := pem.Decode(data)
	if block == nil {
		return nil, errors.New("invalid PEM private key")
	}
	if parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
		ecKey, ok := parsed.(*ecdsa.PrivateKey)
		if !ok {
			return nil, errors.New("private key is not ECDSA")
		}
		return ecKey, nil
	}
	ecKey, err := x509.ParseECPrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("parse ECDSA private key: %w", err)
	}
	return ecKey, nil
}

func readPEMInput(pemText, path string) ([]byte, error) {
	if trimmed := strings.TrimSpace(pemText); trimmed != "" {
		return []byte(trimmed), nil
	}
	if trimmed := strings.TrimSpace(path); trimmed != "" {
		data, err := os.ReadFile(trimmed)
		if err != nil {
			return nil, err
		}
		return data, nil
	}
	return nil, errors.New("private key is required")
}
