package channel

const (
	channelWebPush = "web_push"
	channelSMS     = "sms"
	healthOK       = "ok"
)

type setWebPushRequest struct {
	Enabled *bool `json:"enabled" validate:"required" example:"false"`
} //@name WebPushChannelUpdate

type channelResponse struct {
	Channel   string `json:"channel" enums:"web_push,sms" example:"web_push"`
	Available bool   `json:"available"`
	Enabled   bool   `json:"enabled"`
	Health    string `json:"health" enums:"ok,credentials_rejected" example:"ok"`
} //@name Channel

type channelList struct {
	Channels []channelResponse `json:"channels"`
} //@name ChannelList

type notificationText struct {
	Message      string   `json:"message" enums:"joined,near_front,called,queue_paused,queue_resumed,ticket_skipped,ticket_removed,queue_closed,queue_deleted" example:"called"`
	Title        string   `json:"title" maxLength:"80" example:"It's your turn at {queue}"`
	Body         string   `json:"body" maxLength:"200" example:"Ticket {ticket}, your table is ready."`
	Customized   bool     `json:"customized"`
	DefaultTitle string   `json:"default_title" maxLength:"80" example:"It's your turn at {queue}"`
	DefaultBody  string   `json:"default_body" maxLength:"200" example:"Ticket {ticket}, please come to {counter}."`
	Placeholders []string `json:"placeholders" enums:"queue,ticket,counter,place" example:"queue,ticket,counter"`
} //@name NotificationText

type notificationTextList struct {
	Texts []notificationText `json:"texts"`
} //@name NotificationTextList

type setTextRequest struct {
	Title string `json:"title" maxLength:"80" example:"It's your turn at {queue}"`
	Body  string `json:"body" maxLength:"200" example:"Ticket {ticket}, your table is ready."`
} //@name NotificationTextUpdate
