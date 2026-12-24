package live

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/ratelimiter"
	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"
)

type fakeSub struct{ c chan int64 }

func (f *fakeSub) C() <-chan int64 { return f.c }
func (f *fakeSub) Close()          {}

type testView struct {
	N int `json:"n"`
}

type sseEvent struct {
	ID      string
	Event   string
	Data    string
	Comment string
	Retry   string
}

type sseReader struct {
	t    *testing.T
	body io.ReadCloser
	r    *bufio.Reader
}

func (s *sseReader) next(within time.Duration) (sseEvent, error) {
	s.t.Helper()
	type result struct {
		e   sseEvent
		err error
	}
	ch := make(chan result, 1)
	go func() {
		var e sseEvent
		for {
			line, err := s.r.ReadString('\n')
			if err != nil {
				ch <- result{e, err}
				return
			}
			line = strings.TrimSuffix(line, "\n")
			if line == "" {
				ch <- result{e, nil}
				return
			}
			switch {
			case strings.HasPrefix(line, ":"):
				e.Comment = strings.TrimSpace(line[1:])
			case strings.HasPrefix(line, "id: "):
				e.ID = line[4:]
			case strings.HasPrefix(line, "event: "):
				e.Event = line[7:]
			case strings.HasPrefix(line, "data: "):
				e.Data = line[6:]
			case strings.HasPrefix(line, "retry: "):
				e.Retry = line[7:]
			}
		}
	}()
	select {
	case r := <-ch:
		return r.e, r.err
	case <-time.After(within):
		s.t.Fatalf("no event within %v", within)
		return sseEvent{}, nil
	}
}

type harness struct {
	t      *testing.T
	srv    *httptest.Server
	sub    *fakeSub
	done   chan struct{}
	first  Frame
	reload ReloadFunc
	st     Streamer
	until  time.Time
	ended  func() bool
}

func newHarness(t *testing.T, timeouts time.Duration) *harness {
	t.Helper()
	h := &harness{
		t:     t,
		sub:   &fakeSub{c: make(chan int64, 1)},
		done:  make(chan struct{}),
		first: Frame{Version: 3, View: testView{N: 3}},
		st:    Streamer{Ping: time.Hour, WriteWindow: DefaultWriteWindow, Logger: zap.NewNop().Sugar()},
	}
	h.reload = func(n int64) (Frame, error) { return Frame{Version: n, View: testView{N: int(n)}}, nil }
	logger := zap.NewNop().Sugar()
	r := chi.NewRouter()
	r.Use(httpx.NoStore)
	r.Use(httpx.RequestLogger(logger))
	r.Use(httpx.Recoverer(logger))
	r.Use(httpx.RateLimiterMiddleware(ratelimiter.NewFixedWindowRateLimiter(t.Context(), 1000, time.Minute), logger))
	r.Get("/stream", func(w http.ResponseWriter, r *http.Request) {
		h.st.ServeUntil(w, r, h.sub, h.done, Session{Until: h.until, Ended: h.ended}, h.first, func(n int64) (Frame, error) { return h.reload(n) }, func(m Message) any {
			out := map[string]any{"type": m.Type, "version": m.Version}
			if m.View != nil {
				out["view"] = m.View
			}
			if m.End != nil {
				out["end"] = m.End
			}
			return out
		})
	})
	h.srv = httptest.NewUnstartedServer(r)
	if timeouts > 0 {
		h.srv.Config.WriteTimeout = timeouts
		h.srv.Config.ReadTimeout = timeouts
	}
	h.srv.Start()
	t.Cleanup(h.srv.Close)
	return h
}

func (h *harness) open(header http.Header) (*http.Response, *sseReader) {
	h.t.Helper()
	req, err := http.NewRequestWithContext(h.t.Context(), http.MethodGet, h.srv.URL+"/stream", nil)
	if err != nil {
		h.t.Fatal(err)
	}
	for k, v := range header {
		req.Header[k] = v
	}
	resp, err := h.srv.Client().Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(func() { _ = resp.Body.Close() })
	return resp, &sseReader{t: h.t, body: resp.Body, r: bufio.NewReader(resp.Body)}
}

func (h *harness) start() *sseReader {
	h.t.Helper()
	_, s := h.open(nil)
	if e, err := s.next(time.Second); err != nil || e.Retry != "3000" {
		h.t.Fatalf("first block = %+v, %v; want retry: 3000", e, err)
	}
	e, err := s.next(time.Second)
	if err != nil || e.Event != TypeSnapshot {
		h.t.Fatalf("second block = %+v, %v; want snapshot", e, err)
	}
	return s
}

func decode(t *testing.T, e sseEvent) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(e.Data), &m); err != nil {
		t.Fatalf("data %q: %v", e.Data, err)
	}
	return m
}

func expectClosed(t *testing.T, s *sseReader) {
	t.Helper()
	if _, err := s.next(2 * time.Second); !errors.Is(err, io.EOF) {
		t.Fatalf("stream still open, err = %v", err)
	}
}

func TestStreamWireFormat(t *testing.T) {
	h := newHarness(t, 0)
	resp, s := h.open(http.Header{"Last-Event-ID": {"999"}})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	for k, want := range map[string]string{"Content-Type": "text/event-stream", "Cache-Control": "no-store", "X-Accel-Buffering": "no"} {
		if got := resp.Header.Get(k); got != want {
			t.Fatalf("%s = %q, want %q", k, got, want)
		}
	}
	raw := make([]byte, len("retry: 3000\n\n"))
	if _, err := io.ReadFull(s.r, raw); err != nil || string(raw) != "retry: 3000\n\n" {
		t.Fatalf("start = %q, %v", raw, err)
	}
	want := "id: 3\nevent: snapshot\ndata: {\"type\":\"snapshot\",\"version\":3,\"view\":{\"n\":3}}\n\n"
	raw = make([]byte, len(want))
	if _, err := io.ReadFull(s.r, raw); err != nil || string(raw) != want {
		t.Fatalf("snapshot = %q, %v; want %q", raw, err, want)
	}
	h.sub.c <- 4
	want = "id: 4\nevent: view\ndata: {\"type\":\"view\",\"version\":4,\"view\":{\"n\":4}}\n\n"
	raw = make([]byte, len(want))
	if _, err := io.ReadFull(s.r, raw); err != nil || string(raw) != want {
		t.Fatalf("view = %q, %v; want %q", raw, err, want)
	}
	h.reload = func(n int64) (Frame, error) { return Frame{Version: n, End: ReasonQueueDeleted}, nil }
	h.sub.c <- 5
	want = "event: end\ndata: {\"end\":{\"reason\":\"queue_deleted\"},\"type\":\"end\",\"version\":5}\n\n"
	raw = make([]byte, len(want))
	if _, err := io.ReadFull(s.r, raw); err != nil || string(raw) != want {
		t.Fatalf("end = %q, %v; want %q", raw, err, want)
	}
	expectClosed(t, s)
}

func TestStreamSkipsViewsThatDidNotMove(t *testing.T) {
	h := newHarness(t, 0)
	h.reload = func(n int64) (Frame, error) { return Frame{Version: n, View: testView{N: int(n)}}, nil }
	s := h.start()
	h.sub.c <- 3
	h.sub.c <- 2
	time.Sleep(50 * time.Millisecond)
	h.sub.c <- 6
	e, err := s.next(time.Second)
	if err != nil || e.Event != TypeView || e.ID != "6" {
		t.Fatalf("event = %+v, %v; want view 6 only", e, err)
	}
}

func TestStreamEndsAfterTheFinalView(t *testing.T) {
	h := newHarness(t, 0)
	h.reload = func(n int64) (Frame, error) {
		return Frame{Version: 8, View: testView{N: 8}, End: ReasonTicketEnded}, nil
	}
	s := h.start()
	h.sub.c <- 8
	if e, _ := s.next(time.Second); e.Event != TypeView || e.ID != "8" {
		t.Fatalf("event = %+v, want the final view", e)
	}
	e, _ := s.next(time.Second)
	if e.Event != TypeEnd || decode(t, e)["end"].(map[string]any)["reason"] != ReasonTicketEnded {
		t.Fatalf("event = %+v, want end ticket_ended", e)
	}
	expectClosed(t, s)
}

func TestStreamEndsAtOnceWhenTheFirstFrameEnds(t *testing.T) {
	h := newHarness(t, 0)
	h.first.End = ReasonTicketEnded
	s := h.start()
	e, _ := s.next(time.Second)
	if e.Event != TypeEnd || decode(t, e)["version"].(float64) != 3 {
		t.Fatalf("event = %+v, want end with version 3", e)
	}
	expectClosed(t, s)
}

func TestStreamPings(t *testing.T) {
	h := newHarness(t, 0)
	h.st.Ping = 50 * time.Millisecond
	s := h.start()
	for range 2 {
		if e, _ := s.next(time.Second); e.Comment != "ping" {
			t.Fatalf("event = %+v, want ping", e)
		}
	}
}

type flushRecorder struct {
	*httptest.ResponseRecorder
	chunks chan string
}

func (f *flushRecorder) SetWriteDeadline(time.Time) error { return nil }

func (f *flushRecorder) FlushError() error {
	f.chunks <- f.Body.String()
	f.Body.Reset()
	return nil
}

func TestStreamSendsTheSnapshotInItsFirstWrite(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	w := &flushRecorder{httptest.NewRecorder(), make(chan string, 8)}
	st := Streamer{Ping: time.Hour, WriteWindow: DefaultWriteWindow, Logger: zap.NewNop().Sugar()}
	served := make(chan struct{})
	go func() {
		defer close(served)
		st.Serve(w, httptest.NewRequestWithContext(ctx, http.MethodGet, "/stream", nil), &fakeSub{c: make(chan int64)}, nil,
			Frame{Version: 3, View: testView{N: 3}}, nil, func(m Message) any { return m.View })
	}()
	first := <-w.chunks
	cancel()
	<-served
	if want := "retry: 3000\n\nid: 3\nevent: snapshot\ndata: {\"n\":3}\n\n"; first != want {
		t.Errorf("first write = %q, want %q", first, want)
	}
}

func TestStreamFollowsEveryEventWithAPing(t *testing.T) {
	h := newHarness(t, 0)
	h.st.FollowUp = 20 * time.Millisecond
	s := h.start()
	if e, err := s.next(time.Second); err != nil || e.Comment != "ping" {
		t.Fatalf("after the snapshot = %+v, %v; want a ping", e, err)
	}
	h.sub.c <- 4
	if e, err := s.next(time.Second); err != nil || e.Event != TypeView {
		t.Fatalf("event = %+v, %v; want a view", e, err)
	}
	if e, err := s.next(time.Second); err != nil || e.Comment != "ping" {
		t.Fatalf("after the view = %+v, %v; want a ping", e, err)
	}
}

func TestStreamEndsWhenTheTokenExpires(t *testing.T) {
	h := newHarness(t, 0)
	h.until = time.Now().Add(300 * time.Millisecond)
	s := h.start()
	h.sub.c <- 4
	if e, _ := s.next(time.Second); e.Event != TypeView {
		t.Fatalf("event = %+v, want view", e)
	}
	e, _ := s.next(time.Second)
	if e.Event != TypeEnd || decode(t, e)["end"].(map[string]any)["reason"] != ReasonTokenExpired || decode(t, e)["version"] != 4.0 {
		t.Fatalf("event = %+v, want end token_expired at 4", e)
	}
	if time.Now().Before(h.until) {
		t.Fatal("ended before the token expired")
	}
	expectClosed(t, s)
}

func TestStreamEndsOnShutdown(t *testing.T) {
	h := newHarness(t, 0)
	s := h.start()
	close(h.done)
	e, _ := s.next(time.Second)
	if e.Event != TypeEnd || decode(t, e)["end"].(map[string]any)["reason"] != ReasonServerShutdown {
		t.Fatalf("event = %+v, want end server_shutdown", e)
	}
	expectClosed(t, s)
}

func TestStreamClosesWithoutEndWhenARebuildFails(t *testing.T) {
	h := newHarness(t, 0)
	h.reload = func(int64) (Frame, error) { return Frame{}, errors.New("database gone") }
	s := h.start()
	h.sub.c <- 4
	expectClosed(t, s)
}

func TestStreamOutlivesServerTimeouts(t *testing.T) {
	h := newHarness(t, 300*time.Millisecond)
	h.st.Ping = 100 * time.Millisecond
	s := h.start()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if _, err := s.next(time.Second); err != nil {
			t.Fatalf("stream cut after %v: %v", time.Since(deadline.Add(-time.Second)), err)
		}
	}
	h.sub.c <- 9
	for {
		e, err := s.next(time.Second)
		if err != nil {
			t.Fatalf("stream cut: %v", err)
		}
		if e.Event == TypeView {
			if e.ID != "9" {
				t.Fatalf("view id = %s, want 9", e.ID)
			}
			return
		}
	}
}

func TestStreamRefusesWithoutDeadlineControl(t *testing.T) {
	st := Streamer{Ping: time.Hour, WriteWindow: time.Second, Logger: zap.NewNop().Sugar()}
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/stream", nil)
	st.Serve(rec, req, &fakeSub{c: make(chan int64)}, make(chan struct{}), Frame{Version: 1}, nil, func(m Message) any { return m })
	if rec.Code != http.StatusInternalServerError || !strings.Contains(rec.Body.String(), "internal_error") {
		t.Fatalf("status = %d, body = %s; want 500 internal_error", rec.Code, rec.Body.String())
	}
}

func TestParsePayload(t *testing.T) {
	id, v, err := ParsePayload("12:34")
	if err != nil || id != 12 || v != 34 {
		t.Fatalf("ParsePayload = %d, %d, %v", id, v, err)
	}
	for _, bad := range []string{"", "12", "x:1", "1:x", "0:1", "1:0", "-1:2", "1:2:3"} {
		if _, _, err := ParsePayload(bad); err == nil {
			t.Fatalf("ParsePayload(%q) accepted", bad)
		}
	}
}
