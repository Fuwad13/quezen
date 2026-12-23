package history

import (
	"context"
	"encoding/csv"
	"os"
	"strings"
	"testing"

	"github.com/Fuwad13/quezen/internal/db/postgresql"
	"github.com/Fuwad13/quezen/internal/db/postgresql/pgtest"
	"github.com/google/uuid"
)

func TestMain(m *testing.M) {
	os.Exit(pgtest.Main(m))
}

func TestExportReadsEveryPage(t *testing.T) {
	ctx := context.Background()
	pool := pgtest.New(t)
	user := uuid.Must(uuid.NewV7())
	var queueID int64
	if _, err := pool.Exec(ctx, `INSERT INTO app_user (id, email, display_name) VALUES ($1, 'h@example.test', 'Host')`, user); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `INSERT INTO queue (slug, name) VALUES ('exporttest01', 'Q') RETURNING id`).Scan(&queueID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO queue_member (queue_id, user_id, role) VALUES ($1, $2, 'host')`, queueID, user); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
INSERT INTO ticket (queue_id, number_epoch, number, display_name, token_hash, state, order_key, ended_at)
SELECT $1, 1, n, 'Guest ' || n, sha256(n::text::bytea), 'left', n, '2026-12-10 09:00Z'::timestamptz + n * interval '1 minute'
FROM generate_series(1, 5) AS n`, queueID); err != nil {
		t.Fatal(err)
	}
	svc := NewService(postgresql.NewStore(pool))
	svc.exportPage = 2
	file, err := svc.Export(ctx, user, queueID, Query{From: "2026-12-10"})
	if err != nil {
		t.Fatal(err)
	}
	records, err := csv.NewReader(strings.NewReader(string(file.Body))).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 6 || records[1][1] != "Guest 5" || records[5][1] != "Guest 1" {
		t.Fatalf("records = %v", records)
	}
}

func TestGuardCell(t *testing.T) {
	for in, want := range map[string]string{"=1+1": "'=1+1", "+880": "'+880", "-2": "'-2", "@x": "'@x", "\tx": "'\tx", "\rx": "'\rx", "Rahim": "Rahim", "": ""} {
		if got := guardCell(in); got != want {
			t.Errorf("guardCell(%q) = %q, want %q", in, got, want)
		}
	}
}
