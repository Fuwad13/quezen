package history

import (
	"bytes"
	"context"
	"encoding/csv"
	"fmt"
	"strconv"
	"strings"
	"time"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/ticketfmt"
	"github.com/google/uuid"
)

var csvHeader = []string{"number", "name", "phone", "joined_at", "first_called_at", "service_started_at", "ended_at", "outcome", "wait_seconds", "service_seconds", "counter", "ended_by"}

type Export struct {
	FileName string
	Body     []byte
}

func (s *Service) Export(ctx context.Context, userID uuid.UUID, queueID int64, in Query) (Export, error) {
	var out Export
	err := s.withQueue(ctx, userID, queueID, func(q *repo.Queries, row repo.Queue) error {
		f, err := s.parseFilter(row, in)
		if err != nil {
			return err
		}
		loc, err := time.LoadLocation(row.TimeZone)
		if err != nil {
			return fmt.Errorf("load time zone: %w", err)
		}
		format := ticketfmt.New(row.NumberPrefix, row.NumberDigits)
		var buf bytes.Buffer
		w := csv.NewWriter(&buf)
		if err := w.Write(csvHeader); err != nil {
			return fmt.Errorf("write csv: %w", err)
		}
		var before *cursor
		for {
			rows, err := listRows(ctx, q, row.ID, f, before, s.exportPage)
			if err != nil {
				return err
			}
			for _, r := range rows {
				if err := w.Write(csvRecord(rowOf(repo.GetHistoryTicketRow(r), format), loc)); err != nil {
					return fmt.Errorf("write csv: %w", err)
				}
			}
			if len(rows) < int(s.exportPage) {
				break
			}
			last := rows[len(rows)-1]
			before = &cursor{at: *last.EndedAt, id: last.ID}
		}
		w.Flush()
		if err := w.Error(); err != nil {
			return fmt.Errorf("write csv: %w", err)
		}
		out = Export{FileName: fileName(row.Name, f.rng), Body: buf.Bytes()}
		return nil
	})
	return out, err
}

func csvRecord(r ticketRow, loc *time.Location) []string {
	at := func(t *time.Time) string {
		if t == nil {
			return ""
		}
		return t.In(loc).Format(time.RFC3339)
	}
	num := func(n *int32) string {
		if n == nil {
			return ""
		}
		return strconv.Itoa(int(*n))
	}
	var phone, counter, endedBy string
	if r.Phone != nil {
		phone = *r.Phone
	}
	if r.Counter != nil {
		counter = r.Counter.Name
	}
	if r.EndedBy != nil {
		endedBy = r.EndedBy.DisplayName
	}
	record := []string{r.Label, r.DisplayName, phone, at(&r.JoinedAt), at(r.FirstCalledAt), at(r.ServiceStartedAt), at(r.EndedAt), r.Outcome, num(r.WaitSeconds), num(r.ServiceSeconds), counter, endedBy}
	for i, cell := range record {
		record[i] = guardCell(cell)
	}
	return record
}

func guardCell(s string) string {
	if s != "" && strings.ContainsRune("=+-@\t\r", rune(s[0])) {
		return "'" + s
	}
	return s
}

func fileName(queueName string, rng dayRange) string {
	var b strings.Builder
	dash := false
	for _, r := range strings.ToLower(queueName) {
		if r >= 'a' && r <= 'z' || r >= '0' && r <= '9' {
			b.WriteRune(r)
			dash = false
			continue
		}
		if !dash && b.Len() > 0 {
			b.WriteByte('-')
			dash = true
		}
	}
	slug := strings.TrimRight(b.String(), "-")
	if slug == "" {
		slug = "queue"
	}
	name := slug + "-" + rng.from.Format(dateLayout)
	if !rng.to.Equal(rng.from) {
		name += "-to-" + rng.to.Format(dateLayout)
	}
	return name + ".csv"
}
