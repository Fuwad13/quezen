package notify

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func b64(t *testing.T, s string) []byte {
	t.Helper()
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestEncryptPayloadMatchesRFC8291Example(t *testing.T) {
	local, err := ecdh.P256().NewPrivateKey(b64(t, "yfWPiYE-n46HLnH0KqZOF1fJJU3MYrct3AELtAQ-oRw"))
	if err != nil {
		t.Fatal(err)
	}
	got, err := encryptPayload(
		[]byte("When I grow up, I want to be a watermelon"),
		b64(t, "BCVxsr7N_eNgVRqvHtD0zTZsEc6-VV-JvLexhqUzORcxaOzi6-AYWXvTBHm4bjyPjs7Vd8pZGH6SRpkNtoIAiw4"),
		b64(t, "BTBZMqHH6r4Tts7J_aSIgg"),
		b64(t, "DGv6ra1nlYgDCS1FRnbzlw"),
		local,
	)
	if err != nil {
		t.Fatal(err)
	}
	want := "DGv6ra1nlYgDCS1FRnbzlwAAEABBBP4z9KsN6nGRTbVYI_c7VJSPQTBtkgcy27mlmlMoZIIgDll6e3vCYLocInmYWAmS6TlzAC8wEqKK6PBru3jl7A_yl95bQpu6cVPTpK4Mqgkf1CXztLVBSt2Ks3oZwbuwXPXLWyouBWLVWGNWQexSgSxsj_Qulcy4a-fN"
	if s := base64.RawURLEncoding.EncodeToString(got); s != want {
		t.Fatalf("message =\n%s\nwant\n%s", s, want)
	}
}

func TestEncryptPayloadRefusesBadInput(t *testing.T) {
	local, _ := ecdh.P256().GenerateKey(rand.Reader)
	ua, _ := ecdh.P256().GenerateKey(rand.Reader)
	salt := make([]byte, 16)
	auth := make([]byte, 16)
	if _, err := encryptPayload([]byte("x"), bytes.Repeat([]byte{1}, 65), auth, salt, local); err == nil {
		t.Fatal("a key off the curve was accepted")
	}
	if _, err := encryptPayload(make([]byte, 4096-86-16), ua.PublicKey().Bytes(), auth, salt, local); err == nil {
		t.Fatal("an oversized payload was accepted")
	}
	if _, err := encryptPayload(make([]byte, 4096-86-17), ua.PublicKey().Bytes(), auth, salt, local); err != nil {
		t.Fatalf("the largest payload was refused: %v", err)
	}
}

type pushReceiver struct {
	t      *testing.T
	srv    *httptest.Server
	ua     *ecdh.PrivateKey
	auth   []byte
	vapid  *ecdsa.PrivateKey
	status int
	mu     sync.Mutex
	got    []receivedPush
}

type receivedPush struct {
	header  http.Header
	payload pushPayload
	claims  map[string]any
}

func newPushReceiver(t *testing.T, vapid *ecdsa.PrivateKey) *pushReceiver {
	t.Helper()
	ua, err := ecdh.P256().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	r := &pushReceiver{t: t, ua: ua, auth: make([]byte, 16), vapid: vapid, status: http.StatusCreated}
	_, _ = rand.Read(r.auth)
	r.srv = httptest.NewTLSServer(http.HandlerFunc(r.serve))
	t.Cleanup(r.srv.Close)
	return r
}

func (r *pushReceiver) serve(w http.ResponseWriter, req *http.Request) {
	body, _ := io.ReadAll(req.Body)
	plain, err := decryptPush(body, r.ua, r.auth)
	if err != nil {
		r.t.Errorf("decrypt push: %v", err)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	var p pushPayload
	if err := json.Unmarshal(plain, &p); err != nil {
		r.t.Errorf("decode payload %q: %v", plain, err)
	}
	claims, err := verifyVAPID(req.Header.Get("Authorization"), &r.vapid.PublicKey)
	if err != nil {
		r.t.Errorf("vapid: %v", err)
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	r.mu.Lock()
	r.got = append(r.got, receivedPush{header: req.Header.Clone(), payload: p, claims: claims})
	status := r.status
	r.mu.Unlock()
	w.WriteHeader(status)
}

func (r *pushReceiver) received() []receivedPush {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]receivedPush(nil), r.got...)
}

func decryptPush(body []byte, ua *ecdh.PrivateKey, auth []byte) ([]byte, error) {
	if len(body) < 86 {
		return nil, io.ErrUnexpectedEOF
	}
	salt, rs, idLen := body[:16], binary.BigEndian.Uint32(body[16:20]), int(body[20])
	if rs != 4096 || idLen != 65 {
		return nil, io.ErrUnexpectedEOF
	}
	asPub, err := ecdh.P256().NewPublicKey(body[21 : 21+idLen])
	if err != nil {
		return nil, err
	}
	secret, err := ua.ECDH(asPub)
	if err != nil {
		return nil, err
	}
	info := append(append([]byte("WebPush: info\x00"), ua.PublicKey().Bytes()...), asPub.Bytes()...)
	ikm, _ := hkdf.Key(sha256.New, secret, auth, string(info), 32)
	cek, _ := hkdf.Key(sha256.New, ikm, salt, "Content-Encoding: aes128gcm\x00", 16)
	nonce, _ := hkdf.Key(sha256.New, ikm, salt, "Content-Encoding: nonce\x00", 12)
	block, _ := aes.NewCipher(cek)
	gcm, _ := cipher.NewGCM(block)
	plain, err := gcm.Open(nil, nonce, body[21+idLen:], nil)
	if err != nil {
		return nil, err
	}
	plain = bytes.TrimRight(plain, "\x00")
	if len(plain) == 0 || plain[len(plain)-1] != 0x02 {
		return nil, io.ErrUnexpectedEOF
	}
	return plain[:len(plain)-1], nil
}

func verifyVAPID(header string, pub *ecdsa.PublicKey) (map[string]any, error) {
	rest, ok := strings.CutPrefix(header, "vapid t=")
	token, key, ok2 := strings.Cut(rest, ", k=")
	if !ok || !ok2 {
		return nil, io.ErrUnexpectedEOF
	}
	own, _ := pub.Bytes()
	if key != base64.RawURLEncoding.EncodeToString(own) {
		return nil, io.ErrUnexpectedEOF
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return nil, io.ErrUnexpectedEOF
	}
	head, _ := base64.RawURLEncoding.DecodeString(parts[0])
	if string(head) != `{"typ":"JWT","alg":"ES256"}` {
		return nil, io.ErrUnexpectedEOF
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || len(sig) != 64 {
		return nil, io.ErrUnexpectedEOF
	}
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if !ecdsa.Verify(pub, digest[:], new(big.Int).SetBytes(sig[:32]), new(big.Int).SetBytes(sig[32:])) {
		return nil, io.ErrUnexpectedEOF
	}
	raw, _ := base64.RawURLEncoding.DecodeString(parts[1])
	var claims map[string]any
	if err := json.Unmarshal(raw, &claims); err != nil {
		return nil, err
	}
	return claims, nil
}

func newTestWebPush(t *testing.T, client *http.Client) (*WebPush, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	own, _ := key.PublicKey.Bytes()
	return &WebPush{key: key, publicKey: base64.RawURLEncoding.EncodeToString(own), subject: "mailto:ops@example.test", client: client}, key
}

func TestPushSendsEncryptedSignedMessage(t *testing.T) {
	wp, key := newTestWebPush(t, nil)
	r := newPushReceiver(t, key)
	wp.client = r.srv.Client()
	payload := []byte(`{"v":1,"ticket_ref":"q3Kd8sV0pLmN2xYzA1bC4e","trigger":"called","title":"T","body":"B","tag":"q3Kd8sV0pLmN2xYzA1bC4e:called","require_interaction":true}`)
	res, gone := wp.push(t.Context(), r.srv.URL+"/send/abc", r.ua.PublicKey().Bytes(), r.auth, payload, pushDeliveries[TriggerCalled], "q3Kd8sV0pLmN2xYzA1bC4e")
	if res.Outcome != OutcomeDelivered || res.ProviderStatus != http.StatusCreated || gone {
		t.Fatalf("result = %+v gone %v", res, gone)
	}
	got := r.received()
	if len(got) != 1 {
		t.Fatalf("received %d pushes", len(got))
	}
	h := got[0].header
	if h.Get("TTL") != "600" || h.Get("Urgency") != "high" || h.Get("Topic") != "q3Kd8sV0pLmN2xYzA1bC4e" || h.Get("Content-Encoding") != "aes128gcm" || h.Get("Content-Type") != "application/octet-stream" {
		t.Fatalf("headers = %v", h)
	}
	p := got[0].payload
	if p.V != 1 || p.Trigger != "called" || p.TicketRef != "q3Kd8sV0pLmN2xYzA1bC4e" || p.Tag != "q3Kd8sV0pLmN2xYzA1bC4e:called" || !p.RequireInteraction {
		t.Fatalf("payload = %+v", p)
	}
	c := got[0].claims
	exp, _ := c["exp"].(float64)
	if c["aud"] != r.srv.URL || c["sub"] != "mailto:ops@example.test" || exp < float64(time.Now().Unix()) || exp > float64(time.Now().Add(24*time.Hour).Unix()) {
		t.Fatalf("claims = %v", c)
	}
}

func TestPushClassifiesAnswers(t *testing.T) {
	cases := []struct {
		status  int
		outcome string
		code    string
		gone    bool
	}{
		{http.StatusCreated, OutcomeDelivered, "", false},
		{http.StatusOK, OutcomeDelivered, "", false},
		{http.StatusNotFound, OutcomePermanent, "subscription_gone", true},
		{http.StatusGone, OutcomePermanent, "subscription_gone", true},
		{http.StatusTooManyRequests, OutcomeTransient, "push_service_unavailable", false},
		{http.StatusInternalServerError, OutcomeTransient, "push_service_unavailable", false},
		{http.StatusServiceUnavailable, OutcomeTransient, "push_service_unavailable", false},
		{http.StatusBadRequest, OutcomePermanent, "push_rejected", false},
		{http.StatusForbidden, OutcomePermanent, "push_rejected", false},
		{http.StatusRequestEntityTooLarge, OutcomePermanent, "push_rejected", false},
	}
	wp, key := newTestWebPush(t, nil)
	r := newPushReceiver(t, key)
	wp.client = r.srv.Client()
	for _, c := range cases {
		r.mu.Lock()
		r.status = c.status
		r.mu.Unlock()
		res, gone := wp.push(t.Context(), r.srv.URL, r.ua.PublicKey().Bytes(), r.auth, []byte(`{}`), pushDeliveries[TriggerJoined], "ref")
		if res.Outcome != c.outcome || res.ErrorCode != c.code || gone != c.gone || res.ProviderStatus != c.status {
			t.Errorf("status %d: result = %+v gone %v", c.status, res, gone)
		}
	}
	r.srv.Close()
	res, gone := wp.push(t.Context(), r.srv.URL, r.ua.PublicKey().Bytes(), r.auth, []byte(`{}`), pushDeliveries[TriggerJoined], "ref")
	if res.Outcome != OutcomeTransient || res.ErrorCode != "network_error" || gone {
		t.Fatalf("closed server: result = %+v", res)
	}
	res, _ = wp.push(t.Context(), "https://push.example.test/x", bytes.Repeat([]byte{1}, 65), r.auth, []byte(`{}`), pushDeliveries[TriggerJoined], "ref")
	if res.Outcome != OutcomePermanent || res.ErrorCode != "invalid_subscription" {
		t.Fatalf("bad key: result = %+v", res)
	}
}

func TestPushClientRefusesPrivateAddresses(t *testing.T) {
	wp, key := newTestWebPush(t, NewPushClient())
	r := newPushReceiver(t, key)
	res, _ := wp.push(t.Context(), r.srv.URL, r.ua.PublicKey().Bytes(), r.auth, []byte(`{}`), pushDeliveries[TriggerJoined], "ref")
	if res.Outcome != OutcomePermanent || res.ErrorCode != "endpoint_blocked" {
		t.Fatalf("result = %+v", res)
	}
	if len(r.received()) != 0 {
		t.Fatal("a private address was reached")
	}
	for _, addr := range []string{"127.0.0.1:443", "10.0.0.1:443", "192.168.1.1:443", "169.254.169.254:443", "[::1]:443", "[fd00::1]:443", "0.0.0.0:443", "[::ffff:127.0.0.1]:443"} {
		if err := publicOnly("tcp", addr, nil); err == nil {
			t.Errorf("%s allowed", addr)
		}
	}
	if err := publicOnly("tcp", "142.250.80.10:443", nil); err != nil {
		t.Errorf("public address refused: %v", err)
	}
}

func TestPushDeliveriesFollowThePlan(t *testing.T) {
	want := map[string]string{
		TriggerJoined:      "normal 3600",
		TriggerNearFront:   "high 900",
		TriggerCalled:      "high 600",
		TriggerQueueStatus: "normal 1800",
		TriggerEnded:       "normal 3600",
	}
	for trigger, w := range want {
		d := pushDeliveries[trigger]
		if got := d.urgency + " " + big.NewInt(int64(d.ttl/time.Second)).String(); got != w {
			t.Errorf("%s = %s, want %s", trigger, got, w)
		}
	}
}
