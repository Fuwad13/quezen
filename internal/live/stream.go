package live

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/metrics"
	"github.com/go-chi/chi/v5/middleware"
	"go.uber.org/zap"
)

const (
	TypeSnapshot = "snapshot"
	TypeView     = "view"
	TypeEnd      = "end"

	ReasonTicketEnded    = "ticket_ended"
	ReasonQueueDeleted   = "queue_deleted"
	ReasonServerShutdown = "server_shutdown"
	ReasonTokenExpired   = "token_expired"
	ReasonAccessRevoked  = "access_revoked"
	ReasonSessionEnded   = "session_ended"

	DefaultPing        = 15 * time.Second
	DefaultFollowUp    = time.Second
	DefaultWriteWindow = 30 * time.Second
	retryMillis        = 3000
)

type End struct {
	Reason string `json:"reason" enums:"ticket_ended,queue_deleted,session_ended,token_expired,access_revoked,server_shutdown"`
} //@name StreamEnd

type Message struct {
	Type    string
	Version int64
	View    any
	End     *End
}

type Frame struct {
	Version int64
	View    any
	End     string
}

type ReloadFunc func(notified int64) (Frame, error)

type EncodeFunc func(Message) any

type Session struct {
	Until time.Time
	Ended func() bool
}

type Streamer struct {
	Ping        time.Duration
	FollowUp    time.Duration
	WriteWindow time.Duration
	Logger      *zap.SugaredLogger
}

func NewStreamer(logger *zap.SugaredLogger) Streamer {
	return Streamer{Ping: DefaultPing, FollowUp: DefaultFollowUp, WriteWindow: DefaultWriteWindow, Logger: logger}
}

type writer struct {
	w      http.ResponseWriter
	rc     *http.ResponseController
	window time.Duration
	encode EncodeFunc
}

func (st Streamer) Serve(w http.ResponseWriter, r *http.Request, sub Subscription, done <-chan struct{}, first Frame, reload ReloadFunc, encode EncodeFunc) {
	st.ServeUntil(w, r, sub, done, Session{}, first, reload, encode)
}

func (st Streamer) ServeUntil(w http.ResponseWriter, r *http.Request, sub Subscription, done <-chan struct{}, session Session, first Frame, reload ReloadFunc, encode EncodeFunc) {
	rc := http.NewResponseController(w)
	out := &writer{w: w, rc: rc, window: st.WriteWindow, encode: encode}
	if err := out.extend(); err != nil {
		st.fail(w, r, err)
		return
	}
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-store")
	h.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	retry := "retry: " + strconv.Itoa(retryMillis) + "\n\n"
	if out.prefixed(retry, Message{Type: TypeSnapshot, Version: first.Version, View: first.View}) != nil {
		return
	}
	last := first.Version
	if first.End != "" {
		_ = out.end(last, first.End)
		return
	}

	ping := time.NewTicker(st.Ping)
	defer ping.Stop()
	var followUp <-chan time.Time
	if st.FollowUp > 0 {
		followUp = time.After(st.FollowUp)
	}
	var expired <-chan time.Time
	if !session.Until.IsZero() {
		expiry := time.NewTimer(time.Until(session.Until))
		defer expiry.Stop()
		expired = expiry.C
	}
	for {
		select {
		case <-r.Context().Done():
			if closed(done) {
				_ = out.end(last, ReasonServerShutdown)
			}
			return
		case <-done:
			_ = out.end(last, ReasonServerShutdown)
			return
		case <-expired:
			_ = out.end(last, ReasonTokenExpired)
			return
		case <-ping.C:
			if session.Ended != nil && session.Ended() {
				_ = out.end(last, ReasonSessionEnded)
				return
			}
			if out.raw(": ping\n\n") != nil {
				return
			}
		case <-followUp:
			followUp = nil
			if out.raw(": ping\n\n") != nil {
				return
			}
		case change := <-sub.C():
			f, err := reload(change.Version)
			if err != nil {
				if r.Context().Err() == nil {
					st.Logger.Errorw("stream rebuild failed", "error", err, "request_id", middleware.GetReqID(r.Context()))
				}
				return
			}
			if f.View != nil && f.Version > last {
				if out.event(Message{Type: TypeView, Version: f.Version, View: f.View}) != nil {
					return
				}
				if !change.At.IsZero() {
					metrics.ObserveFanout(time.Since(change.At))
				}
				last = f.Version
				if st.FollowUp > 0 {
					followUp = time.After(st.FollowUp)
				}
			}
			if f.End != "" {
				_ = out.end(max(last, f.Version, change.Version), f.End)
				return
			}
		}
	}
}

func (st Streamer) fail(w http.ResponseWriter, r *http.Request, err error) {
	st.Logger.Errorw("stream setup failed", "error", err, "request_id", middleware.GetReqID(r.Context()))
	_ = httpx.WriteProblem(w, r, http.StatusInternalServerError, "internal_error", "Internal server error")
}

func closed(done <-chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

func (o *writer) extend() error {
	if err := o.rc.SetWriteDeadline(time.Now().Add(o.window)); err != nil {
		return fmt.Errorf("extend write deadline: %w", err)
	}
	return nil
}

func (o *writer) raw(s string) error {
	if err := o.extend(); err != nil {
		return err
	}
	if _, err := o.w.Write([]byte(s)); err != nil {
		return err
	}
	return o.rc.Flush()
}

func (o *writer) event(m Message) error {
	return o.prefixed("", m)
}

func (o *writer) prefixed(prefix string, m Message) error {
	body, err := json.Marshal(o.encode(m))
	if err != nil {
		return fmt.Errorf("encode stream event: %w", err)
	}
	var b bytes.Buffer
	b.WriteString(prefix)
	if m.Type != TypeEnd {
		b.WriteString("id: " + strconv.FormatInt(m.Version, 10) + "\n")
	}
	b.WriteString("event: " + m.Type + "\ndata: ")
	b.Write(body)
	b.WriteString("\n\n")
	return o.raw(b.String())
}

func (o *writer) end(version int64, reason string) error {
	return o.event(Message{Type: TypeEnd, Version: version, End: &End{Reason: reason}})
}
