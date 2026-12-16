package notify

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"syscall"
	"time"

	"github.com/Fuwad13/quezen/internal/config"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	pushRecordSize  = 4096
	pushMaxBody     = 4096
	pushHeaderLen   = 16 + 4 + 1 + 65
	vapidTokenLife  = 12 * time.Hour
	pushSendTimeout = 10 * time.Second
)

var errBlockedAddress = errors.New("push endpoint address is not public")

type pushDelivery struct {
	urgency string
	ttl     time.Duration
}

var pushDeliveries = map[string]pushDelivery{
	TriggerJoined:      {urgency: "normal", ttl: time.Hour},
	TriggerNearFront:   {urgency: "high", ttl: 15 * time.Minute},
	TriggerCalled:      {urgency: "high", ttl: 10 * time.Minute},
	TriggerQueueStatus: {urgency: "normal", ttl: 30 * time.Minute},
	TriggerEnded:       {urgency: "normal", ttl: time.Hour},
}

type pushPayload struct {
	V                  int    `json:"v"`
	TicketRef          string `json:"ticket_ref"`
	Trigger            string `json:"trigger"`
	Title              string `json:"title"`
	Body               string `json:"body"`
	Tag                string `json:"tag"`
	RequireInteraction bool   `json:"require_interaction"`
}

type WebPush struct {
	pool      *pgxpool.Pool
	key       *ecdsa.PrivateKey
	publicKey string
	subject   string
	client    *http.Client
}

func NewWebPush(pool *pgxpool.Pool, vapid config.VAPIDConfig, client *http.Client) *WebPush {
	return &WebPush{pool: pool, key: vapid.PrivateKey, publicKey: vapid.PublicKey, subject: vapid.Subject, client: client}
}

func NewPushClient() *http.Client {
	dialer := &net.Dialer{Timeout: 5 * time.Second, Control: publicOnly}
	return &http.Client{
		Timeout: pushSendTimeout,
		Transport: &http.Transport{
			DialContext:           dialer.DialContext,
			ForceAttemptHTTP2:     true,
			TLSHandshakeTimeout:   5 * time.Second,
			ResponseHeaderTimeout: pushSendTimeout,
			MaxIdleConns:          100,
			IdleConnTimeout:       90 * time.Second,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func publicOnly(_, address string, _ syscall.RawConn) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return errBlockedAddress
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return errBlockedAddress
	}
	ip = ip.Unmap()
	if !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.IsLoopback() || ip.IsLinkLocalUnicast() {
		return errBlockedAddress
	}
	return nil
}

func (p *WebPush) Name() string {
	return ChannelWebPush
}

func (p *WebPush) Send(ctx context.Context, d Delivery) (Result, error) {
	q := repo.New(p.pool)
	subs, err := q.ListTicketPushSubscriptions(ctx, d.TicketID)
	if err != nil {
		return Result{}, fmt.Errorf("list push subscriptions: %w", err)
	}
	if len(subs) == 0 {
		return Result{}, ErrNoTarget
	}
	payload, err := json.Marshal(pushPayload{
		V:                  1,
		TicketRef:          d.TicketRef,
		Trigger:            d.Trigger,
		Title:              d.Message.Title,
		Body:               d.Message.Body,
		Tag:                d.TicketRef + ":" + d.Trigger,
		RequireInteraction: d.Message.RequireInteraction,
	})
	if err != nil {
		return Result{}, fmt.Errorf("encode push payload: %w", err)
	}
	opts, ok := pushDeliveries[d.Trigger]
	if !ok {
		opts = pushDelivery{urgency: "normal", ttl: time.Hour}
	}
	var delivered, transient, permanent *Result
	for _, sub := range subs {
		res, gone := p.push(ctx, sub.Endpoint, sub.P256dh, sub.Auth, payload, opts, d.TicketRef)
		if gone {
			if err := q.DeleteGonePushSubscription(ctx, sub.ID); err != nil {
				return Result{}, fmt.Errorf("delete gone push subscription: %w", err)
			}
		}
		switch res.Outcome {
		case OutcomeDelivered:
			delivered = &res
		case OutcomeTransient:
			transient = &res
		default:
			permanent = &res
		}
	}
	switch {
	case delivered != nil:
		return *delivered, nil
	case transient != nil:
		return *transient, nil
	}
	return *permanent, nil
}

func (p *WebPush) push(ctx context.Context, endpoint string, p256dh, auth, payload []byte, opts pushDelivery, topic string) (Result, bool) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" || u.Host == "" {
		return Result{Outcome: OutcomePermanent, ErrorCode: "invalid_subscription"}, false
	}
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		return Result{Outcome: OutcomeTransient, ErrorCode: "encryption_failed"}, false
	}
	local, err := ecdh.P256().GenerateKey(rand.Reader)
	if err != nil {
		return Result{Outcome: OutcomeTransient, ErrorCode: "encryption_failed"}, false
	}
	body, err := encryptPayload(payload, p256dh, auth, salt, local)
	if err != nil {
		return Result{Outcome: OutcomePermanent, ErrorCode: "invalid_subscription"}, false
	}
	token, err := vapidToken(p.key, u.Scheme+"://"+u.Host, p.subject, time.Now().Add(vapidTokenLife))
	if err != nil {
		return Result{Outcome: OutcomeTransient, ErrorCode: "signing_failed"}, false
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return Result{Outcome: OutcomePermanent, ErrorCode: "invalid_subscription"}, false
	}
	req.Header.Set("Authorization", "vapid t="+token+", k="+p.publicKey)
	req.Header.Set("Content-Encoding", "aes128gcm")
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("TTL", strconv.Itoa(int(opts.ttl/time.Second)))
	req.Header.Set("Urgency", opts.urgency)
	req.Header.Set("Topic", topic)
	resp, err := p.client.Do(req)
	if err != nil {
		if errors.Is(err, errBlockedAddress) {
			return Result{Outcome: OutcomePermanent, ErrorCode: "endpoint_blocked"}, false
		}
		return Result{Outcome: OutcomeTransient, ErrorCode: "network_error"}, false
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	_ = resp.Body.Close()
	res := Result{ProviderStatus: resp.StatusCode}
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		res.Outcome = OutcomeDelivered
	case resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone:
		res.Outcome, res.ErrorCode = OutcomePermanent, "subscription_gone"
		return res, true
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
		res.Outcome, res.ErrorCode = OutcomeTransient, "push_service_unavailable"
	default:
		res.Outcome, res.ErrorCode = OutcomePermanent, "push_rejected"
	}
	return res, false
}

func encryptPayload(plaintext, uaPublic, authSecret, salt []byte, local *ecdh.PrivateKey) ([]byte, error) {
	if len(authSecret) != 16 || len(salt) != 16 {
		return nil, errors.New("auth secret and salt must be 16 bytes")
	}
	if pushHeaderLen+len(plaintext)+1+16 > pushMaxBody {
		return nil, errors.New("push payload too large")
	}
	ua, err := ecdh.P256().NewPublicKey(uaPublic)
	if err != nil {
		return nil, fmt.Errorf("parse subscription key: %w", err)
	}
	secret, err := local.ECDH(ua)
	if err != nil {
		return nil, fmt.Errorf("derive shared secret: %w", err)
	}
	asPublic := local.PublicKey().Bytes()
	info := make([]byte, 0, 14+65+65)
	info = append(info, "WebPush: info\x00"...)
	info = append(info, uaPublic...)
	info = append(info, asPublic...)
	ikm, err := hkdf.Key(sha256.New, secret, authSecret, string(info), 32)
	if err != nil {
		return nil, fmt.Errorf("derive input key: %w", err)
	}
	cek, err := hkdf.Key(sha256.New, ikm, salt, "Content-Encoding: aes128gcm\x00", 16)
	if err != nil {
		return nil, fmt.Errorf("derive content key: %w", err)
	}
	nonce, err := hkdf.Key(sha256.New, ikm, salt, "Content-Encoding: nonce\x00", 12)
	if err != nil {
		return nil, fmt.Errorf("derive nonce: %w", err)
	}
	block, err := aes.NewCipher(cek)
	if err != nil {
		return nil, fmt.Errorf("new cipher: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("new gcm: %w", err)
	}
	out := make([]byte, 0, pushHeaderLen+len(plaintext)+1+gcm.Overhead())
	out = append(out, salt...)
	out = binary.BigEndian.AppendUint32(out, pushRecordSize)
	out = append(out, byte(len(asPublic)))
	out = append(out, asPublic...)
	record := append(append(make([]byte, 0, len(plaintext)+1), plaintext...), 0x02)
	return gcm.Seal(out, nonce, record, nil), nil
}

func vapidToken(key *ecdsa.PrivateKey, audience, subject string, expires time.Time) (string, error) {
	enc := base64.RawURLEncoding
	claims, err := json.Marshal(map[string]any{"aud": audience, "exp": expires.Unix(), "sub": subject})
	if err != nil {
		return "", fmt.Errorf("encode vapid claims: %w", err)
	}
	signing := enc.EncodeToString([]byte(`{"typ":"JWT","alg":"ES256"}`)) + "." + enc.EncodeToString(claims)
	digest := sha256.Sum256([]byte(signing))
	r, s, err := ecdsa.Sign(rand.Reader, key, digest[:])
	if err != nil {
		return "", fmt.Errorf("sign vapid token: %w", err)
	}
	sig := make([]byte, 64)
	r.FillBytes(sig[:32])
	s.FillBytes(sig[32:])
	return signing + "." + enc.EncodeToString(sig), nil
}
