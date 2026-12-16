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
