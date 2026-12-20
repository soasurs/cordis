package sfu

import (
	"errors"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const defaultTokenTTLSeconds = 3600

// Grant describes the room permissions encoded in an SFU access token.
type Grant struct {
	Room           string
	Identity       string
	Name           string
	CanPublish     bool
	CanSubscribe   bool
	CanPublishData bool
	Metadata       string
}

// ConnectionInfo contains the SFU endpoint and short-lived room access token.
type ConnectionInfo struct {
	URL       string
	Room      string
	Token     string
	ExpiresAt int64
}

// TokenIssuer mints short-lived SFU access tokens for authorized voice participants.
type TokenIssuer interface {
	IssueToken(grant Grant) (ConnectionInfo, error)
}

// LiveKitConfig configures LiveKit-compatible HS256 JWT token issuance.
type LiveKitConfig struct {
	URL             string
	APIKey          string
	APISecret       string
	TokenTTLSeconds int
}

// LiveKitIssuer signs LiveKit-compatible HS256 access tokens.
type LiveKitIssuer struct {
	url       string
	apiKey    string
	apiSecret []byte
	ttl       time.Duration
	now       func() time.Time
}

// NewLiveKitIssuer validates cfg and returns a LiveKitIssuer.
func NewLiveKitIssuer(cfg LiveKitConfig) (*LiveKitIssuer, error) {
	url := strings.TrimSpace(cfg.URL)
	if url == "" {
		return nil, errors.New("sfu: url is required")
	}
	apiKey := strings.TrimSpace(cfg.APIKey)
	if apiKey == "" {
		return nil, errors.New("sfu: api key is required")
	}
	apiSecret := strings.TrimSpace(cfg.APISecret)
	if apiSecret == "" {
		return nil, errors.New("sfu: api secret is required")
	}
	ttlSeconds := cfg.TokenTTLSeconds
	if ttlSeconds <= 0 {
		ttlSeconds = defaultTokenTTLSeconds
	}
	return &LiveKitIssuer{
		url:       url,
		apiKey:    apiKey,
		apiSecret: []byte(apiSecret),
		ttl:       time.Duration(ttlSeconds) * time.Second,
		now:       time.Now,
	}, nil
}

type liveKitVideoGrant struct {
	RoomJoin       bool   `json:"roomJoin"`
	Room           string `json:"room"`
	CanPublish     bool   `json:"canPublish"`
	CanSubscribe   bool   `json:"canSubscribe"`
	CanPublishData bool   `json:"canPublishData"`
}

// IssueToken returns ConnectionInfo containing a signed HS256 LiveKit JWT.
func (i *LiveKitIssuer) IssueToken(grant Grant) (ConnectionInfo, error) {
	room := strings.TrimSpace(grant.Room)
	if room == "" {
		return ConnectionInfo{}, errors.New("sfu: room is required")
	}
	identity := strings.TrimSpace(grant.Identity)
	if identity == "" {
		return ConnectionInfo{}, errors.New("sfu: identity is required")
	}
	now := i.now()
	expiresAt := now.Add(i.ttl)
	claims := jwt.MapClaims{
		"iss": i.apiKey,
		"sub": identity,
		"nbf": now.Unix(),
		"iat": now.Unix(),
		"exp": expiresAt.Unix(),
		"video": liveKitVideoGrant{
			RoomJoin:       true,
			Room:           room,
			CanPublish:     grant.CanPublish,
			CanSubscribe:   grant.CanSubscribe,
			CanPublishData: grant.CanPublishData,
		},
	}
	if name := strings.TrimSpace(grant.Name); name != "" {
		claims["name"] = name
	}
	if grant.Metadata != "" {
		claims["metadata"] = grant.Metadata
	}
	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(i.apiSecret)
	if err != nil {
		return ConnectionInfo{}, err
	}
	return ConnectionInfo{
		URL:       i.url,
		Room:      room,
		Token:     token,
		ExpiresAt: expiresAt.UnixMilli(),
	}, nil
}
