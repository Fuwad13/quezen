package notify

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/live"
	"github.com/Fuwad13/quezen/internal/metrics"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/Fuwad13/quezen/internal/ticketfmt"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"go.uber.org/zap"
)

const (
	jobStatusSent   = "sent"
	jobStatusFailed = "failed"

	attemptRetry = "retry"

	ticketWaiting = "waiting"
	ticketCalled  = "called"

	workerBatch       = 20
	workerLease       = 60 * time.Second
	workerPoll        = 2 * time.Second
	workerSendTimeout = 20 * time.Second
	workerDBTimeout   = 5 * time.Second
)

var retryDelays = []time.Duration{10 * time.Second, 40 * time.Second, 160 * time.Second}

var errLeaseLost = errors.New("job lease lost")

type jobParams struct {
	PeopleAhead  int32  `json:"people_ahead"`
	EWTMinutes   *int32 `json:"ewt_minutes"`
	Crossing     int32  `json:"crossing"`
	QueueState   string `json:"queue_state"`
	EndState     string `json:"end_state"`
	QueueDeleted bool   `json:"queue_deleted"`
}

type Worker struct {
	store       postgresql.Store
	channels    map[string]Channel
	logger      *zap.SugaredLogger
	wake        chan struct{}
	sendTimeout time.Duration
}

func NewWorker(store postgresql.Store, logger *zap.SugaredLogger, channels ...Channel) *Worker {
	w := &Worker{store: store, channels: make(map[string]Channel, len(channels)), logger: logger, wake: make(chan struct{}, 1), sendTimeout: workerSendTimeout}
	for _, c := range channels {
		w.channels[c.Name()] = c
	}
	return w
}

func (w *Worker) WithSendTimeout(d time.Duration) *Worker {
	w.sendTimeout = d
	return w
}

func (w *Worker) Wake() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

type wakingBroadcaster struct {
	live.Broadcaster
	w *Worker
}

func (b wakingBroadcaster) Publish(queueID, version int64) {
	b.Broadcaster.Publish(queueID, version)
	b.w.Wake()
}

func (b wakingBroadcaster) Resync() {
	b.Broadcaster.Resync()
	b.w.Wake()
}

func (w *Worker) WakeOn(b live.Broadcaster) live.Broadcaster {
	return wakingBroadcaster{Broadcaster: b, w: w}
}

func (w *Worker) Run(ctx context.Context) {
	w.logger.Infow("notification worker started")
	defer w.logger.Infow("notification worker stopped")
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-w.wake:
		case <-timer.C:
		}
		n, err := w.RunDue(ctx)
		if err != nil && ctx.Err() == nil {
			w.logger.Errorw("notification worker pass failed", "error", err)
		}
		next := workerPoll
		if err == nil && n == workerBatch {
			next = 0
		}
		timer.Reset(next)
	}
}

func (w *Worker) RunDue(ctx context.Context) (int, error) {
	if ctx.Err() != nil {
		return 0, nil
	}
	q := w.store.Queries()
	if _, err := q.ReleaseExpiredNotificationJobs(ctx); err != nil {
		return 0, fmt.Errorf("release expired jobs: %w", err)
	}
	jobs, err := q.ClaimNotificationJobs(ctx, repo.ClaimNotificationJobsParams{LeaseSeconds: int32(workerLease / time.Second), Batch: workerBatch})
	if err != nil {
		return 0, fmt.Errorf("claim jobs: %w", err)
	}
	claimedAt := time.Now()
	var wg sync.WaitGroup
	for _, j := range jobs {
		wg.Go(func() {
			if err := w.process(context.WithoutCancel(ctx), j, claimedAt); err != nil && !errors.Is(err, errLeaseLost) {
				w.logger.Errorw("notification job failed", "job_id", j.ID, "ticket_id", j.TicketID, "trigger", j.Trigger, "error", err)
			}
		})
	}
	wg.Wait()
	return len(jobs), nil
}

func (w *Worker) process(ctx context.Context, j repo.ClaimNotificationJobsRow, claimedAt time.Time) error {
	q := w.store.Queries()
	ch, ok := w.channels[j.Channel]
	if !ok {
		return w.stale(ctx, q, j)
	}
	var p jobParams
	if err := json.Unmarshal(j.Params, &p); err != nil {
		return w.record(ctx, j, Result{Outcome: OutcomePermanent, ErrorCode: "invalid_params"}, 0)
	}
	message := messageOf(j.Trigger, p)
	dctx, cancel := context.WithTimeout(ctx, workerDBTimeout)
	t, err := q.GetSendTarget(dctx, repo.GetSendTargetParams{Channel: j.Channel, Message: message, TicketID: j.TicketID})
	cancel()
	if errors.Is(err, pgx.ErrNoRows) {
		return w.stale(ctx, q, j)
	}
	if err != nil {
		return fmt.Errorf("get send target: %w", err)
	}
	if !current(j.Trigger, p, t) {
		return w.stale(ctx, q, j)
	}
	msg, err := render(message, customText(t), dataOf(p, t.QueueName, t.Number, ticketfmt.New(t.NumberPrefix, t.NumberDigits), counterName(t)))
	if err != nil {
		w.logger.Errorw("render notification", "job_id", j.ID, "trigger", j.Trigger, "error", err)
		return w.record(ctx, j, Result{Outcome: OutcomePermanent, ErrorCode: "render_failed"}, 0)
	}
	sctx, cancel := context.WithTimeout(ctx, w.sendTimeout)
	res, err := ch.Send(sctx, Delivery{TicketID: j.TicketID, TicketRef: ticketRef(t.TokenHash), Trigger: j.Trigger, Message: msg})
	lag := servedDelays(j.Attempts) + time.Duration(j.LateSeconds*float64(time.Second)) + time.Since(claimedAt)
	cancel()
	if errors.Is(err, ErrNoTarget) {
		return w.stale(ctx, q, j)
	}
	if err != nil {
		w.logger.Errorw("send notification", "job_id", j.ID, "channel", j.Channel, "error", err)
		res = Result{Outcome: OutcomeTransient, ErrorCode: "internal_error"}
	}
	w.logger.Infow("notification attempt", "job_id", j.ID, "ticket_id", j.TicketID, "trigger", j.Trigger, "channel", j.Channel, "outcome", res.Outcome, "error_code", res.ErrorCode, "provider_status", res.ProviderStatus)
	return w.record(ctx, j, res, lag)
}

func retryDelay(attempts int32) time.Duration {
	return retryDelays[min(int(attempts), len(retryDelays)-1)]
}

func servedDelays(attempts int32) time.Duration {
	var total time.Duration
	for i := range attempts {
		total += retryDelay(i)
	}
	return total
}

func current(trigger string, p jobParams, t repo.GetSendTargetRow) bool {
	if !t.NotificationsOn || !t.ChannelOn {
		return false
	}
	if t.QueueDeleted != (trigger == TriggerEnded && p.QueueDeleted) {
		return false
	}
	switch trigger {
	case TriggerJoined:
		return t.State == ticketWaiting
	case TriggerNearFront:
		return t.State == ticketWaiting && !t.NearFrontArmed && t.NearFrontCrossings == p.Crossing
	case TriggerCalled:
		return t.State == ticketCalled
	case TriggerQueueStatus:
		return t.State == ticketWaiting && t.QueueState == access.QueueState(p.QueueState)
	case TriggerEnded:
		return t.State == p.EndState
	}
	return false
}

func ticketRef(tokenHash []byte) string {
	if len(tokenHash) < 16 {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(tokenHash[:16])
}

func (w *Worker) stale(ctx context.Context, q repo.Querier, j repo.ClaimNotificationJobsRow) error {
	ctx, cancel := context.WithTimeout(ctx, workerDBTimeout)
	defer cancel()
	n, err := q.MarkNotificationJobStale(ctx, repo.MarkNotificationJobStaleParams{ID: j.ID, LeaseUntil: j.LeaseUntil})
	if err != nil {
		return fmt.Errorf("mark job stale: %w", err)
	}
	if n == 0 {
		return errLeaseLost
	}
	return nil
}

func (w *Worker) record(ctx context.Context, j repo.ClaimNotificationJobsRow, res Result, lag time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, workerDBTimeout)
	defer cancel()
	attempt := j.Attempts + 1
	code := pgtype.Text{String: res.ErrorCode, Valid: res.ErrorCode != ""}
	insertAttempt := func(q repo.Querier) error {
		if err := q.InsertNotificationAttempt(ctx, repo.InsertNotificationAttemptParams{
			JobID:          j.ID,
			Attempt:        attempt,
			Outcome:        res.Outcome,
			ErrorCode:      code,
			ProviderStatus: pgtype.Int4{Int32: int32(res.ProviderStatus), Valid: res.ProviderStatus != 0},
		}); err != nil {
			return fmt.Errorf("insert attempt: %w", err)
		}
		return nil
	}
	if res.Outcome == OutcomeTransient && attempt < j.MaxAttempts {
		delay := retryDelay(j.Attempts)
		err := w.store.InTx(ctx, func(q repo.Querier) error {
			n, err := q.RetryNotificationJob(ctx, repo.RetryNotificationJobParams{DelaySeconds: int32(delay / time.Second), ErrorCode: code, ID: j.ID, LeaseUntil: j.LeaseUntil})
			if err != nil {
				return fmt.Errorf("schedule retry: %w", err)
			}
			if n == 0 {
				return errLeaseLost
			}
			return insertAttempt(q)
		})
		if err == nil {
			metrics.NotificationAttempt(j.Channel, attemptRetry)
		}
		return err
	}
	status := jobStatusFailed
	if res.Outcome == OutcomeDelivered {
		status = jobStatusSent
	}
	err := w.store.InTx(ctx, func(q repo.Querier) error {
		qu, err := q.LockTicketQueue(ctx, j.TicketID)
		if errors.Is(err, pgx.ErrNoRows) {
			return errLeaseLost
		}
		if err != nil {
			return fmt.Errorf("lock queue: %w", err)
		}
		n, err := q.FinishNotificationJob(ctx, repo.FinishNotificationJobParams{Status: status, ErrorCode: code, ID: j.ID, LeaseUntil: j.LeaseUntil})
		if err != nil {
			return fmt.Errorf("finish job: %w", err)
		}
		if n == 0 {
			return errLeaseLost
		}
		if err := insertAttempt(q); err != nil {
			return err
		}
		if err := q.SetTicketDeliveryStatus(ctx, repo.SetTicketDeliveryStatusParams{ID: j.TicketID, LastDeliveryStatus: pgtype.Text{String: status, Valid: true}}); err != nil {
			return fmt.Errorf("set delivery status: %w", err)
		}
		if !qu.Live {
			return nil
		}
		v, err := q.BumpQueueVersion(ctx, qu.ID)
		if err != nil {
			return fmt.Errorf("bump queue version: %w", err)
		}
		return queuecmd.InsertEvent(ctx, q, qu.ID, v.Version, queuecmd.Event{
			Type:     "delivery_status_changed",
			Actor:    queuecmd.SystemActor(),
			TicketID: &j.TicketID,
			Payload:  map[string]string{"status": status, "trigger": j.Trigger, "channel": j.Channel},
		})
	})
	if err != nil {
		return err
	}
	metrics.NotificationAttempt(j.Channel, status)
	if status == jobStatusSent {
		metrics.ObserveNotificationLag(j.Channel, lag)
	}
	return nil
}

func customText(t repo.GetSendTargetRow) *Text {
	if !t.CustomTitle.Valid || !t.CustomBody.Valid {
		return nil
	}
	return &Text{Title: t.CustomTitle.String, Body: t.CustomBody.String}
}

func counterName(t repo.GetSendTargetRow) string {
	if t.CounterCount < 2 || !t.CounterName.Valid {
		return ""
	}
	return t.CounterName.String
}
