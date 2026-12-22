package history

import (
	"net/http"
	"strconv"

	"github.com/Fuwad13/quezen/internal/auth"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

type Handler struct {
	svc         *Service
	requireUser func(http.Handler) http.Handler
	logger      *zap.SugaredLogger
}

func NewHandler(svc *Service, requireUser func(http.Handler) http.Handler, logger *zap.SugaredLogger) *Handler {
	return &Handler{svc: svc, requireUser: requireUser, logger: logger}
}

func (h *Handler) Routes(r chi.Router) {
	r.Group(func(r chi.Router) {
		r.Use(h.requireUser)
		r.Get("/queues/{queueId}/history", h.list)
		r.Get("/queues/{queueId}/history.csv", h.export)
		r.Get("/queues/{queueId}/history/summary", h.summary)
		r.Get("/queues/{queueId}/history/day", h.day)
		r.Get("/queues/{queueId}/history/{ticketId}", h.ticket)
	})
}

// @Summary		List finished tickets
// @Description	The queue's finished tickets (served, no_show, left, removed, cancelled) that ended in a range of days, newest end first. `from` and `to` are dates in the queue's `time_zone`, both included; each defaults to the other, and both to today. The range is at most 31 days. Filter by `outcome` and by `counter_id` (the counter the ticket was last called to). Page with `limit` and the `next_cursor` from the previous page, keeping the same filters; `next_cursor` is null on the last page.
// @Description	Each row has the full phone, the formatted `label`, `first_called_at` (the first call; a move back does not clear it), `wait_seconds` (first call minus join, null when never called), `service_seconds` (end minus service start, null when service was never started, also when a called ticket was served directly), the counter (kept when the counter was later removed) and `ended_by`, the member who served, skipped or removed it (null when the joiner left, the queue cancelled it or the member's account is gone).
// @Description	Needs `queue.view_history` (host or manager), else 403 `forbidden` with `required_permission`. A queue that does not exist, is deleted, or that the caller is not a member of answers 404 `not_found`. Field errors: `/from` and `/to` give `invalid_format` for a date that is not `YYYY-MM-DD`, `/to` gives `out_of_range` when before `from` or more than 31 days on; `/outcome` gives `not_allowed`; `/counter_id` gives `invalid_format`; `/limit` gives `out_of_range`; `/cursor` gives `invalid_format`.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token.
// @Tags			history
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId		path		int		true	"Queue id"								minimum(1)
// @Param			from		query		string	false	"First day, in the queue's time zone"	format(date)
// @Param			to			query		string	false	"Last day, included"					format(date)
// @Param			outcome		query		string	false	"Only this outcome"						Enums(served, no_show, left, removed, cancelled)
// @Param			counter_id	query		int		false	"Only tickets at this counter"			minimum(1)
// @Param			limit		query		int		false	"Page size"								minimum(1)	maximum(200)	default(50)
// @Param			cursor		query		string	false	"next_cursor from the previous page"
// @Success		200			{object}	historyPage
// @Failure		401			{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403			{object}	httpx.Problem	"forbidden (with required_permission)"
// @Failure		404			{object}	httpx.Problem	"not_found"
// @Failure		422			{object}	httpx.Problem	"validation_failed"
// @Failure		429			{object}	httpx.Problem	"rate_limited"
// @Header			429			{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500			{object}	httpx.Problem	"internal_error"
// @Failure		503			{object}	httpx.Problem	"timeout"
// @Router			/queues/{queueId}/history [get]
func (h *Handler) list(w http.ResponseWriter, r *http.Request) {
	queueID, in, ok := h.query(w, r)
	if !ok {
		return
	}
	page, err := h.svc.List(r.Context(), userID(r), queueID, in)
	if err != nil {
		queuecmd.WriteError(w, r, h.logger, err)
		return
	}
	_ = httpx.Write(w, http.StatusOK, page)
}

// @Summary		Download finished tickets as CSV
// @Description	The rows of GET /queues/{queueId}/history for the same range and filters, all of them, as a CSV file with a header row: `number` (the formatted label), `name`, `phone`, `joined_at`, `first_called_at`, `service_started_at`, `ended_at` (RFC 3339 in the queue's `time_zone`), `outcome`, `wait_seconds`, `service_seconds`, `counter` (its name) and `ended_by` (the member's name). Empty cells mean null. Cells are quoted as CSV needs, and a cell that starts with `=`, `+`, `-`, `@`, a tab or a carriage return gets a leading `'` so spreadsheets show it as text; phone numbers therefore read `'+880...`.
// @Description	`Content-Disposition` names the file after the queue and the range, such as `morning-clinic-2026-12-21.csv` or `morning-clinic-2026-12-01-to-2026-12-21.csv`. `limit` and `cursor` do not apply.
// @Description	Needs `queue.view_history` (host or manager), else 403 `forbidden` with `required_permission`. Errors are problem+json, as on the list, and come before any CSV.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token, so a plain link or `<a download>` works in the browser.
// @Tags			history
// @Produce		text/csv,application/problem+json
// @Security		BearerAuth
// @Param			queueId		path		int					true	"Queue id"								minimum(1)
// @Param			from		query		string				false	"First day, in the queue's time zone"	format(date)
// @Param			to			query		string				false	"Last day, included"					format(date)
// @Param			outcome		query		string				false	"Only this outcome"						Enums(served, no_show, left, removed, cancelled)
// @Param			counter_id	query		int					false	"Only tickets at this counter"			minimum(1)
// @Success		200			{file}		file				"text/csv; charset=utf-8"
// @Header			200			{string}	Content-Disposition	"attachment; filename=\"morning-clinic-2026-12-21.csv\""
// @Failure		401			{object}	httpx.Problem		"unauthenticated, token_expired, account_disabled"
// @Failure		403			{object}	httpx.Problem		"forbidden (with required_permission)"
// @Failure		404			{object}	httpx.Problem		"not_found"
// @Failure		422			{object}	httpx.Problem		"validation_failed"
// @Failure		429			{object}	httpx.Problem		"rate_limited"
// @Header			429			{integer}	Retry-After			"Seconds to wait before retrying"
// @Failure		500			{object}	httpx.Problem		"internal_error"
// @Failure		503			{object}	httpx.Problem		"timeout"
// @Router			/queues/{queueId}/history.csv [get]
func (h *Handler) export(w http.ResponseWriter, r *http.Request) {
	queueID, in, ok := h.query(w, r)
	if !ok {
		return
	}
	file, err := h.svc.Export(r.Context(), userID(r), queueID, in)
	if err != nil {
		queuecmd.WriteError(w, r, h.logger, err)
		return
	}
	w.Header().Set("Content-Type", "text/csv; charset=utf-8")
	w.Header().Set("Content-Disposition", `attachment; filename="`+file.FileName+`"`)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(file.Body)
}

// @Summary		Summarise history by day
// @Description	One entry per day of the range (`from` and `to` as on the list, at most 31 days), empty days included, oldest first. `joined` counts tickets that joined that day; the other figures count tickets that ended that day: `served`, `no_show`, `left`, `removed`, `cancelled`, `avg_wait_seconds` and `max_wait_seconds` over those that were called, and `avg_service_seconds` over those whose service was started. An average or maximum with nothing to measure is null.
// @Description	`counters` gives the same figures, without `joined`, for each counter that had a ticket end that day, by the counter the ticket was last called to, in position order; removed counters are kept. Tickets never called count only in the day's figures.
// @Description	Needs `queue.view_history` (host or manager), else 403 `forbidden` with `required_permission`. Field errors as on the list for `/from` and `/to`.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token.
// @Tags			history
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId	path		int		true	"Queue id"								minimum(1)
// @Param			from	query		string	false	"First day, in the queue's time zone"	format(date)
// @Param			to		query		string	false	"Last day, included"					format(date)
// @Success		200		{object}	summary
// @Failure		401		{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403		{object}	httpx.Problem	"forbidden (with required_permission)"
// @Failure		404		{object}	httpx.Problem	"not_found"
// @Failure		422		{object}	httpx.Problem	"validation_failed"
// @Failure		429		{object}	httpx.Problem	"rate_limited"
// @Header			429		{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500		{object}	httpx.Problem	"internal_error"
// @Failure		503		{object}	httpx.Problem	"timeout"
// @Router			/queues/{queueId}/history/summary [get]
func (h *Handler) summary(w http.ResponseWriter, r *http.Request) {
	queueID, in, ok := h.query(w, r)
	if !ok {
		return
	}
	out, err := h.svc.Summary(r.Context(), userID(r), queueID, in)
	if err != nil {
		queuecmd.WriteError(w, r, h.logger, err)
		return
	}
	_ = httpx.Write(w, http.StatusOK, out)
}

// @Summary		Show a day in 15-minute steps
// @Description	One day of the queue in 15-minute steps of local clock time, oldest first. `date` is a day in the queue's `time_zone`, today when absent. `steps` runs from the step of the day's first join through the current step (today) or the step of the day's last join, first call, service start or end (past days), with quiet steps included, and is empty when nobody joined that day. Activity before the day's first join, on tickets carried over from the day before, is not in any step. A day with a clock change is shorter or longer, so use `start` (UTC) and not the position in the list.
// @Description	In each step, `joined` counts tickets that joined, `served` tickets that ended served, and `left_uncalled` tickets whose joiner left without ever being called. `avg_wait_seconds` is the average time from join to first call over the tickets first called in the step, null when there were none.
// @Description	`usual_days` is how many of the 4 previous same weekdays had at least one join (0 to 4). `usual_avg_wait_seconds` is the average wait over all first calls on those days in the step with the same local clock time, null when there were none.
// @Description	Needs `queue.view_history` (host or manager), else 403 `forbidden` with `required_permission`. A queue that does not exist, is deleted, or that the caller is not a member of answers 404 `not_found`. Field errors: `/date` gives `invalid_format` for a date that is not `YYYY-MM-DD` and `out_of_range` for a date after today.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token.
// @Tags			history
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId	path		int		true	"Queue id"											minimum(1)
// @Param			date	query		string	false	"The day, in the queue's time zone, default today"	format(date)
// @Success		200		{object}	dayDetail
// @Failure		401		{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403		{object}	httpx.Problem	"forbidden (with required_permission)"
// @Failure		404		{object}	httpx.Problem	"not_found"
// @Failure		422		{object}	httpx.Problem	"validation_failed"
// @Failure		429		{object}	httpx.Problem	"rate_limited"
// @Header			429		{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500		{object}	httpx.Problem	"internal_error"
// @Failure		503		{object}	httpx.Problem	"timeout"
// @Router			/queues/{queueId}/history/day [get]
func (h *Handler) day(w http.ResponseWriter, r *http.Request) {
	queueID, ok := pathID(r, "queueId")
	if !ok {
		queuecmd.WriteError(w, r, h.logger, queuecmd.ErrNotFound)
		return
	}
	out, err := h.svc.Day(r.Context(), userID(r), queueID, r.URL.Query().Get("date"))
	if err != nil {
		queuecmd.WriteError(w, r, h.logger, err)
		return
	}
	_ = httpx.Write(w, http.StatusOK, out)
}

// @Summary		Get a ticket's history
// @Description	One ticket of the queue, shaped as a history row (an active ticket has no `ended_at` and its `outcome` is its current state), with its `timeline`: every queue event about it, oldest first, with the event `type`, its time and who did it. `actor.type` is `user` (a member, with `user_id` and `display_name`, both null when the account is gone), `joiner` (the person in line) or `system`. A `ticket_called` step also has the `counter` it was called to. Never tokens or refs.
// @Description	Needs `queue.view_history` (host or manager), else 403 `forbidden` with `required_permission`. An unknown ticket, or one of another queue, answers 404 `not_found`.
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token.
// @Tags			history
// @Produce		json,application/problem+json
// @Security		BearerAuth
// @Param			queueId		path		int	true	"Queue id"	minimum(1)
// @Param			ticketId	path		int	true	"Ticket id"	minimum(1)
// @Success		200			{object}	ticketDetail
// @Failure		401			{object}	httpx.Problem	"unauthenticated, token_expired, account_disabled"
// @Failure		403			{object}	httpx.Problem	"forbidden (with required_permission)"
// @Failure		404			{object}	httpx.Problem	"not_found"
// @Failure		429			{object}	httpx.Problem	"rate_limited"
// @Header			429			{integer}	Retry-After		"Seconds to wait before retrying"
// @Failure		500			{object}	httpx.Problem	"internal_error"
// @Failure		503			{object}	httpx.Problem	"timeout"
// @Router			/queues/{queueId}/history/{ticketId} [get]
func (h *Handler) ticket(w http.ResponseWriter, r *http.Request) {
	queueID, ok := pathID(r, "queueId")
	if !ok {
		queuecmd.WriteError(w, r, h.logger, queuecmd.ErrNotFound)
		return
	}
	ticketID, ok := pathID(r, "ticketId")
	if !ok {
		queuecmd.WriteError(w, r, h.logger, errTicketNotFound)
		return
	}
	out, err := h.svc.Ticket(r.Context(), userID(r), queueID, ticketID)
	if err != nil {
		queuecmd.WriteError(w, r, h.logger, err)
		return
	}
	_ = httpx.Write(w, http.StatusOK, out)
}

func (h *Handler) query(w http.ResponseWriter, r *http.Request) (int64, Query, bool) {
	queueID, ok := pathID(r, "queueId")
	if !ok {
		queuecmd.WriteError(w, r, h.logger, queuecmd.ErrNotFound)
		return 0, Query{}, false
	}
	v := r.URL.Query()
	in := Query{From: v.Get("from"), To: v.Get("to"), Outcome: v.Get("outcome"), CounterID: v.Get("counter_id"), Cursor: v.Get("cursor")}
	if s := v.Get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 {
			n = -1
		}
		in.Limit = n
	}
	return queueID, in, true
}

func pathID(r *http.Request, name string) (int64, bool) {
	id, err := strconv.ParseInt(chi.URLParam(r, name), 10, 64)
	return id, err == nil && id > 0
}

func userID(r *http.Request) uuid.UUID {
	p, _ := auth.PrincipalFromContext(r.Context())
	return p.User.ID
}
