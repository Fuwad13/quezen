package channel

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/Fuwad13/quezen/internal/access"
	"github.com/Fuwad13/quezen/internal/db/postgresql"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Service struct {
	pool    *pgxpool.Pool
	webPush bool
}

func NewService(pool *pgxpool.Pool, webPushAvailable bool) *Service {
	return &Service{pool: pool, webPush: webPushAvailable}
}

func (s *Service) List(ctx context.Context, userID uuid.UUID, queueID int64) (channelList, error) {
	var list channelList
	err := postgresql.WithSnapshot(ctx, s.pool, func(q *repo.Queries) error {
		_, err := q.GetQueueWithPermission(ctx, repo.GetQueueWithPermissionParams{
			UserID:     userID,
			Permission: access.QueueView,
			QueueID:    queueID,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return queuecmd.Refusal(ctx, q, queueID, userID, access.QueueView)
		}
		if err != nil {
			return fmt.Errorf("get queue: %w", err)
		}
		rows, err := q.ListChannelSettings(ctx, queueID)
		if err != nil {
			return fmt.Errorf("list channel settings: %w", err)
		}
		webPush := s.webPushChannel(true, healthOK)
		sms := channelResponse{Channel: channelSMS, Health: healthOK}
		for _, row := range rows {
			switch row.Channel {
			case channelWebPush:
				webPush = s.webPushChannel(row.Enabled, row.Health)
			case channelSMS:
				sms.Enabled, sms.Health = row.Enabled, row.Health
			}
		}
		list.Channels = []channelResponse{webPush, sms}
		return nil
	})
	return list, err
}

func (s *Service) SetWebPush(ctx context.Context, userID uuid.UUID, idem queuecmd.Idempotency, queueID int64, enabled bool) (queuecmd.Response, error) {
	return queuecmd.Run(ctx, s.pool, queuecmd.UserScope(userID), idem, func(q *repo.Queries) (int, any, error) {
		row, err := queuecmd.LockQueue(ctx, q, queueID, userID, access.QueueManageChannels)
		if err != nil {
			return 0, nil, err
		}
		current, err := q.GetChannelSetting(ctx, repo.GetChannelSettingParams{QueueID: row.ID, Channel: channelWebPush})
		if errors.Is(err, pgx.ErrNoRows) {
			current, err = repo.GetChannelSettingRow{Enabled: true, Health: healthOK}, nil
		}
		if err != nil {
			return 0, nil, fmt.Errorf("get channel setting: %w", err)
		}
		if current.Enabled == enabled {
			return http.StatusOK, s.webPushChannel(current.Enabled, current.Health), nil
		}
		saved, err := q.UpsertWebPushSetting(ctx, repo.UpsertWebPushSettingParams{QueueID: row.ID, Enabled: enabled, UpdatedBy: &userID})
		if err != nil {
			return 0, nil, fmt.Errorf("save channel setting: %w", err)
		}
		bumped, err := q.BumpQueueVersion(ctx, row.ID)
		if err != nil {
			return 0, nil, fmt.Errorf("bump queue version: %w", err)
		}
		if err := queuecmd.InsertEvent(ctx, q, bumped.ID, bumped.Version, queuecmd.Event{
			Type:    "channel_updated",
			Actor:   queuecmd.UserActor(userID),
			Payload: map[string]any{"channel": channelWebPush, "enabled": enabled},
		}); err != nil {
			return 0, nil, err
		}
		return http.StatusOK, s.webPushChannel(saved.Enabled, saved.Health), nil
	})
}

func (s *Service) webPushChannel(enabled bool, health string) channelResponse {
	return channelResponse{Channel: channelWebPush, Available: s.webPush, Enabled: enabled, Health: health}
}
