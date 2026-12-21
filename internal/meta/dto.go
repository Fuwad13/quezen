package meta

type metaLimits struct {
	QueuesPerHost              int  `json:"queues_per_host" minimum:"1" example:"10"`
	MembersPerQueue            int  `json:"members_per_queue" minimum:"1" example:"20"`
	PendingInvitationsPerQueue int  `json:"pending_invitations_per_queue" minimum:"1" example:"20"`
	ActiveTicketsPerQueue      int  `json:"active_tickets_per_queue" minimum:"1" example:"500"`
	RetentionDays              *int `json:"retention_days" minimum:"1" extensions:"x-nullable"`
} //@name MetaLimits

type metaResponse struct {
	APIVersion       string     `json:"api_version" example:"1.0.0"`
	WebPushPublicKey *string    `json:"web_push_public_key" extensions:"x-nullable"`
	Channels         []string   `json:"channels" enums:"web_push,sms"`
	Limits           metaLimits `json:"limits"`
} //@name Meta
