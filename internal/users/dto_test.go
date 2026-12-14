package users

import (
	"testing"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
)

func TestToUserResponseAvatarURL(t *testing.T) {
	u := repo.AppUser{ID: uuid.Must(uuid.NewV7()), Email: "jane@example.com", DisplayName: "Jane"}

	if got := toUserResponse(u); got.AvatarURL != nil {
		t.Fatalf("AvatarURL = %q, want nil", *got.AvatarURL)
	}

	u.AvatarUrl = pgtype.Text{String: "https://example.com/a.png", Valid: true}
	got := toUserResponse(u)
	if got.AvatarURL == nil || *got.AvatarURL != "https://example.com/a.png" {
		t.Fatalf("AvatarURL = %v, want https://example.com/a.png", got.AvatarURL)
	}
	if got.ID != u.ID || got.Email != u.Email || got.DisplayName != u.DisplayName {
		t.Fatalf("response = %+v", got)
	}
}
