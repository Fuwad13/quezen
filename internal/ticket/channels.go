package ticket

import (
	"context"
	"errors"
	"fmt"

	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/jackc/pgx/v5"
)

const channelWebPush = "web_push"

func (s *Service) WithWebPush(available bool) *Service {
	s.webPush = available
	return s
}

func (s *Service) queueChannels(ctx context.Context, q *repo.Queries, row repo.Queue) (channels, error) {
	if !s.webPush {
		return channelsOf(false, false), nil
	}
	setting, err := q.GetChannelSetting(ctx, repo.GetChannelSettingParams{QueueID: row.ID, Channel: channelWebPush})
	if errors.Is(err, pgx.ErrNoRows) {
		return channelsOf(true, true), nil
	}
	if err != nil {
		return channels{}, fmt.Errorf("get channel setting: %w", err)
	}
	return channelsOf(true, setting.Enabled), nil
}

func channelsOf(webPushAvailable, webPushEnabled bool) channels {
	return channels{WebPush: webPushAvailable && webPushEnabled}
}
