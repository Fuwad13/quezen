package ratelimiter

import "time"

type Name string

type Scope string

type Mode string

const (
	Requests  Name = "requests"
	JoinQueue Name = "join_queue"
	JoinTotal Name = "join_total"
	SignUp    Name = "sign_up"
	Streams   Name = "streams"

	RequestsProtected Name = "requests_protected"

	IP   Scope = "ip"
	User Scope = "user"

	Off     Mode = "off"
	Report  Mode = "report"
	Enforce Mode = "enforce"
)

type ID struct {
	Name  Name
	Scope Scope
}

type Rule struct {
	Limit  int
	Window time.Duration
	Mode   Mode
}

type Settings map[ID]Rule

var ProtectedRule = Rule{Limit: 300, Window: time.Minute, Mode: Enforce}

func Defaults() Settings {
	return Settings{
		{Requests, IP}:    {Limit: 300, Window: time.Minute, Mode: Enforce},
		{Requests, User}:  {Limit: 300, Window: time.Minute, Mode: Enforce},
		{JoinQueue, IP}:   {Limit: 20, Window: time.Minute, Mode: Enforce},
		{JoinQueue, User}: {Limit: 5, Window: time.Minute, Mode: Enforce},
		{JoinTotal, IP}:   {Limit: 200, Window: time.Hour, Mode: Enforce},
		{JoinTotal, User}: {Limit: 30, Window: time.Hour, Mode: Enforce},
		{SignUp, IP}:      {Limit: 5, Window: time.Hour, Mode: Report},
		{Streams, IP}:     {Limit: 300, Mode: Report},
		{Streams, User}:   {Limit: 20, Mode: Report},
	}
}

func (s Settings) Current() Settings {
	return s
}
