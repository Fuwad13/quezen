package ticketfmt

import "testing"

func TestFormat(t *testing.T) {
	cases := []struct {
		format Format
		n      int32
		number string
		label  string
	}{
		{Format{Prefix: "", Digits: 1}, 42, "42", "#42"},
		{Format{Prefix: "", Digits: 1}, 7, "7", "#7"},
		{Format{Prefix: "", Digits: 3}, 42, "042", "#042"},
		{Format{Prefix: "A", Digits: 3}, 42, "042", "A042"},
		{Format{Prefix: "A", Digits: 3}, 1204, "1204", "A1204"},
		{Format{Prefix: "B2", Digits: 1}, 9, "9", "B29"},
		{Format{Prefix: "XYZ", Digits: 5}, 1, "00001", "XYZ00001"},
		{Format{Prefix: "Q", Digits: 5}, 123456, "123456", "Q123456"},
		{Format{Prefix: "", Digits: 2}, 100, "100", "#100"},
		{Format{}, 5, "5", "#5"},
	}
	for _, c := range cases {
		if got := c.format.Number(c.n); got != c.number {
			t.Errorf("%+v.Number(%d) = %q, want %q", c.format, c.n, got, c.number)
		}
		if got := c.format.Label(c.n); got != c.label {
			t.Errorf("%+v.Label(%d) = %q, want %q", c.format, c.n, got, c.label)
		}
	}
}

func TestNew(t *testing.T) {
	if got := New("A", 3); got != (Format{Prefix: "A", Digits: 3}) {
		t.Fatalf("New = %+v", got)
	}
}
