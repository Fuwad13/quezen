package ticketfmt

import "fmt"

const (
	MaxPrefixLen = 3
	MinDigits    = 1
	MaxDigits    = 5
)

type Format struct {
	Prefix string `json:"prefix" maxLength:"3" example:"A"`
	Digits int    `json:"digits" minimum:"1" maximum:"5" example:"3"`
} //@name NumberFormat

func New(prefix string, digits int16) Format {
	return Format{Prefix: prefix, Digits: int(digits)}
}

func (f Format) Number(n int32) string {
	return fmt.Sprintf("%0*d", max(f.Digits, MinDigits), n)
}

func (f Format) Label(n int32) string {
	if f.Prefix == "" {
		return "#" + f.Number(n)
	}
	return f.Prefix + f.Number(n)
}
