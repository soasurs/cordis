package push

import (
	"bytes"
	"context"
	"crypto/rsa"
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
	fcmDefaultBaseURL  = "https://fcm.googleapis.com"
	fcmDefaultTokenURL = "https://oauth2.googleapis.com/token"
	fcmScope           = "https://www.googleapis.com/auth/firebase.messaging"
	fcmTokenRefreshBuf = 5 * time.Minute
)

// FCMConfig configures the Firebase Cloud Messaging HTTP v1 provider.
type FCMConfig struct {
	ProjectID       string
	ClientEmail     string
	PrivateKeyPEM   string
	CredentialsFile string
	BaseURL         string
	TokenURL        string
	HTTPClient      *http.Client
}

// FCMProvider sends notifications via FCM HTTP v1 using OAuth2 service-account JWT assertions.
type FCMProvider struct {
	projectID   string
	clientEmail string
	baseURL     string
	tokenURL    string
	key         *rsa.PrivateKey
	client      *http.Client
	now         func() time.Time

	mu          sync.Mutex
	accessToken string
	expiresAt   time.Time
}

// NewFCMProvider validates cfg (loading CredentialsFile if provided) and returns an FCMProvider.
func NewFCMProvider(cfg FCMConfig) (*FCMProvider, error) {
	projectID := strings.TrimSpace(cfg.ProjectID)
	clientEmail := strings.TrimSpace(cfg.ClientEmail)
	privateKeyPEM := cfg.PrivateKeyPEM
	tokenURL := strings.TrimSpace(cfg.TokenURL)

	if path := strings.TrimSpace(cfg.CredentialsFile); path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("push/fcm: read credentials file: %w", err)
		}
		var creds struct {
			ProjectID   string `json:"project_id"`
			ClientEmail string `json:"client_email"`
			PrivateKey  string `json:"private_key"`
			TokenURI    string `json:"token_uri"`
		}
		if err := json.Unmarshal(raw, &creds); err != nil {
			return nil, fmt.Errorf("push/fcm: parse credentials file: %w", err)
		}
		if projectID == "" {
			projectID = strings.TrimSpace(creds.ProjectID)
		}
		if clientEmail == "" {
			clientEmail = strings.TrimSpace(creds.ClientEmail)
		}
		if strings.TrimSpace(privateKeyPEM) == "" {
			privateKeyPEM = creds.PrivateKey
		}
		if tokenURL == "" {
			tokenURL = strings.TrimSpace(creds.TokenURI)
		}
	}

	if projectID == "" {
		return nil, errors.New("push/fcm: project id is required")
	}
	if clientEmail == "" {
		return nil, errors.New("push/fcm: client email is required")
	}
	key, err := parseRSAPrivateKey(privateKeyPEM)
	if err != nil {
		return nil, fmt.Errorf("push/fcm: %w", err)
	}
	baseURL := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if baseURL == "" {
		baseURL = fcmDefaultBaseURL
	}
	if tokenURL == "" {
		tokenURL = fcmDefaultTokenURL
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	return &FCMProvider{
		projectID:   projectID,
		clientEmail: clientEmail,
		baseURL:     baseURL,
		tokenURL:    tokenURL,
		key:         key,
		client:      client,
		now:         time.Now,
	}, nil
}

// Send delivers notif to an FCM registration token.
func (p *FCMProvider) Send(ctx context.Context, token DeviceToken, notif Notification) error {
	deviceToken := strings.TrimSpace(token.Token)
	if deviceToken == "" {
		return fmt.Errorf("%w: empty fcm token", ErrInvalidToken)
	}
	accessToken, err := p.oauthToken(ctx)
	if err != nil {
		return err
	}

	data := make(map[string]string, len(notif.Data)+3)
	maps.Copy(data, notif.Data)
	if notif.ChannelID > 0 {
		data["channel_id"] = strconv.FormatInt(notif.ChannelID, 10)
	}
	if notif.GuildID > 0 {
		data["guild_id"] = strconv.FormatInt(notif.GuildID, 10)
	}
	if notif.MessageID > 0 {
		data["message_id"] = strconv.FormatInt(notif.MessageID, 10)
	}
	body, err := json.Marshal(map[string]any{
		"message": map[string]any{
			"token": deviceToken,
			"notification": map[string]string{
				"title": notif.Title,
				"body":  notif.Body,
			},
			"data": data,
		},
	})
	if err != nil {
		return fmt.Errorf("push/fcm: marshal payload: %w", err)
	}

	endpoint := fmt.Sprintf("%s/v1/projects/%s/messages:send", p.baseURL, url.PathEscape(p.projectID))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("push/fcm: build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+accessToken)
	req.Header.Set("Content-Type", "application/json")

	resp, err := p.client.Do(req)
	if err != nil {
		return fmt.Errorf("push/fcm: send request: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
	if resp.StatusCode == http.StatusNotFound || isFCMUnregisteredError(raw) {
		return fmt.Errorf("%w: fcm status %d", ErrInvalidToken, resp.StatusCode)
	}
	return fmt.Errorf("push/fcm: status %d", resp.StatusCode)
}

func (p *FCMProvider) oauthToken(ctx context.Context) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.now()
	if p.accessToken != "" && now.Add(fcmTokenRefreshBuf).Before(p.expiresAt) {
		return p.accessToken, nil
	}

	assertion, err := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"iss":   p.clientEmail,
		"scope": fcmScope,
		"aud":   p.tokenURL,
		"iat":   now.Unix(),
		"exp":   now.Add(time.Hour).Unix(),
	}).SignedString(p.key)
	if err != nil {
		return "", fmt.Errorf("push/fcm: sign oauth jwt: %w", err)
	}

	form := url.Values{}
	form.Set("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer")
	form.Set("assertion", assertion)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.tokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return "", fmt.Errorf("push/fcm: build token request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := p.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("push/fcm: exchange token: %w", err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("push/fcm: oauth token status %d", resp.StatusCode)
	}
	var tokenResp struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int64  `json:"expires_in"`
	}
	if err := json.Unmarshal(raw, &tokenResp); err != nil {
		return "", fmt.Errorf("push/fcm: parse oauth token response: %w", err)
	}
	if tokenResp.AccessToken == "" {
		return "", errors.New("push/fcm: empty access token in oauth response")
	}
	ttl := time.Duration(tokenResp.ExpiresIn) * time.Second
	if ttl <= 0 {
		ttl = time.Hour
	}
	p.accessToken = tokenResp.AccessToken
	p.expiresAt = now.Add(ttl)
	return p.accessToken, nil
}

func isFCMUnregisteredError(body []byte) bool {
	var parsed struct {
		Error struct {
			Status  string `json:"status"`
			Details []struct {
				ErrorCode string `json:"errorCode"`
			} `json:"details"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return false
	}
	if parsed.Error.Status == "NOT_FOUND" {
		return true
	}
	for _, detail := range parsed.Error.Details {
		if detail.ErrorCode == "UNREGISTERED" {
			return true
		}
	}
	return false
}

func parseRSAPrivateKey(pemText string) (*rsa.PrivateKey, error) {
	if strings.TrimSpace(pemText) == "" {
		return nil, errors.New("private key is required")
	}
	block, _ := pem.Decode([]byte(pemText))
	if block == nil {
		return nil, errors.New("invalid PEM private key")
	}
	if parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
		rsaKey, ok := parsed.(*rsa.PrivateKey)
		if !ok {
			return nil, errors.New("private key is not RSA")
		}
		return rsaKey, nil
	}
	rsaKey, err := x509.ParsePKCS1PrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("parse RSA private key: %w", err)
	}
	return rsaKey, nil
}
