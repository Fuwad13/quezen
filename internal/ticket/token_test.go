package ticket

import (
	"regexp"
	"testing"

	"github.com/google/uuid"
)

func testSecret() []byte {
	b := make([]byte, 32)
	for i := range b {
		b[i] = byte(i)
	}
	return b
}

func TestDeriveTokenMatchesReference(t *testing.T) {
	key := uuid.MustParse("01890a5d-ac96-774b-bcce-b302099a8057")
	token := deriveToken(testSecret(), 42, key)
	if token != "2f0irnoPnhXBKiHBp8wjb9" {
		t.Fatalf("token = %s", token)
	}
	if ref := ticketRef(hashToken(token)); ref != "SrnQEEEbLLWkFdJ3H-0uCQ" {
		t.Fatalf("ref = %s", ref)
	}
}

func TestDeriveTokenShape(t *testing.T) {
	shape := regexp.MustCompile(`^[0-9A-Za-z]{22}$`)
	seen := map[string]bool{}
	for i := range 500 {
		token := deriveToken(testSecret(), int64(i%3+1), uuid.New())
		if !shape.MatchString(token) {
			t.Fatalf("token %q is not 22 base62 characters", token)
		}
		if seen[token] {
			t.Fatalf("token %q repeated", token)
		}
		seen[token] = true
	}
}

func TestDeriveTokenDependsOnEveryInput(t *testing.T) {
	key := uuid.New()
	base := deriveToken(testSecret(), 1, key)
	if deriveToken(testSecret(), 1, key) != base {
		t.Fatal("same inputs gave another token")
	}
	other := testSecret()
	other[0] ^= 1
	for name, token := range map[string]string{
		"queue":  deriveToken(testSecret(), 2, key),
		"key":    deriveToken(testSecret(), 1, uuid.New()),
		"secret": deriveToken(other, 1, key),
	} {
		if token == base {
			t.Errorf("changing the %s kept the token", name)
		}
	}
}
