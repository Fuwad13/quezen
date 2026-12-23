package ticket

import (
	"net/http"
	"testing"

	"github.com/google/uuid"
)

func (e *memberEnv) ticketLimit(n int) {
	e.t.Helper()
	e.exec(`UPDATE instance_limit SET active_tickets_per_queue = $1`, n)
}

func TestLoweredTicketLimitBlocksNewTicketsOnly(t *testing.T) {
	e := newMemberEnv(t)
	ids := e.ids(3)
	walkIn := func() result {
		return e.walkIn(e.staff, e.q.ID, uuid.NewString(), map[string]any{"display_name": "Late"})
	}
	if v := e.public(e.q.Slug); !v.AcceptsJoins {
		t.Fatalf("public page before = %+v", v)
	}

	e.ticketLimit(2)
	e.wantProblem(e.join(e.q.Slug, uuid.NewString(), map[string]any{"display_name": "Late"}), http.StatusConflict, "queue_full")
	e.wantProblem(walkIn(), http.StatusConflict, "queue_full")
	if v := e.public(e.q.Slug); v.AcceptsJoins || v.BlockedReason == nil || *v.BlockedReason != blockedFull || v.WaitingCount != 3 {
		t.Fatalf("public page over the limit = %+v", v)
	}
	if d := e.dashboard(e.staff); len(d.Tickets) != 3 {
		t.Fatalf("dashboard shows %d of 3 tickets", len(d.Tickets))
	}

	out := e.done(e.act(e.staff, "remove", ids[0], nil))
	e.wantProblem(e.undo(e.staff, out.Version), http.StatusConflict, "undo_not_allowed")
	e.ticketLimit(3)
	e.done(e.undo(e.staff, out.Version))

	e.wantProblem(walkIn(), http.StatusConflict, "queue_full")
	e.ticketLimit(4)
	if res := walkIn(); res.status != http.StatusCreated {
		t.Fatalf("walk-in under the raised limit: %d %s", res.status, res.body)
	}
}

func TestRaisedTicketLimitShowsEveryTicket(t *testing.T) {
	e := newMemberEnv(t)
	e.ticketLimit(600)
	e.exec(`
INSERT INTO ticket (queue_id, number_epoch, number, display_name, token_hash, order_key)
SELECT $1, 1, n + 1000, 'Bulk', sha256(n::text::bytea), n * 1024 FROM generate_series(1, 510) n`, e.q.ID)
	e.added(e.staff, "Late")
	if d := e.dashboard(e.staff); len(d.Tickets) != 511 || d.Counts.Active != 511 {
		t.Fatalf("dashboard shows %d tickets, counts %d", len(d.Tickets), d.Counts.Active)
	}
}
