package usecase

import (
	"context"
	"go-kafka-outbox-clean/internal/gateway/messaging"
	"go-kafka-outbox-clean/internal/repository"
	"time"

	"github.com/sirupsen/logrus"
	"gorm.io/gorm"
)

// OutboxUseCase is the relay side of the transactional outbox. It runs in the
// worker process, polls the outbox table for pending messages, publishes them to
// Kafka, and marks them published. This guarantees at-least-once delivery even if
// the broker was unavailable when the business change was committed.
type OutboxUseCase struct {
	DB               *gorm.DB
	Log              *logrus.Logger
	OutboxRepository *repository.OutboxRepository
	Dispatcher       *messaging.Dispatcher
	BatchSize        int
	MaxRetries       int
}

func NewOutboxUseCase(db *gorm.DB, logger *logrus.Logger, outboxRepository *repository.OutboxRepository,
	dispatcher *messaging.Dispatcher, batchSize int, maxRetries int) *OutboxUseCase {
	if batchSize <= 0 {
		batchSize = 100
	}
	if maxRetries <= 0 {
		maxRetries = 5
	}
	return &OutboxUseCase{
		DB:               db,
		Log:              logger,
		OutboxRepository: outboxRepository,
		Dispatcher:       dispatcher,
		BatchSize:        batchSize,
		MaxRetries:       maxRetries,
	}
}

// Dispatch publishes one batch of pending messages and returns how many were sent.
// Messages are processed in creation order. On a publish failure the attempt is
// recorded; once a message exceeds MaxRetries it is dead-lettered (FAILED) and
// skipped so it cannot block the queue, otherwise the batch stops and resumes on
// the next tick to preserve ordering.
func (c *OutboxUseCase) Dispatch(ctx context.Context) (int, error) {
	tx := c.DB.WithContext(ctx).Begin()
	defer tx.Rollback()

	messages, err := c.OutboxRepository.FindPending(tx, c.BatchSize)
	if err != nil {
		c.Log.WithError(err).Error("failed to load pending outbox messages")
		return 0, err
	}

	published := 0
	for _, message := range messages {
		if sendErr := c.Dispatcher.Send(message.Topic, message.EventKey, []byte(message.Payload)); sendErr != nil {
			attempts := message.RetryCount + 1
			if attempts >= c.MaxRetries {
				c.Log.WithError(sendErr).Errorf("outbox message %s exceeded %d attempts, dead-lettering", message.ID, c.MaxRetries)
				if err := c.OutboxRepository.MarkDeadLettered(tx, message.ID, attempts, sendErr.Error()); err != nil {
					c.Log.WithError(err).Errorf("failed to dead-letter outbox message %s", message.ID)
					return published, err
				}
				continue
			}

			c.Log.WithError(sendErr).Warnf("publish failed for outbox message %s (attempt %d/%d), will retry", message.ID, attempts, c.MaxRetries)
			if err := c.OutboxRepository.MarkFailedAttempt(tx, message.ID, attempts, sendErr.Error()); err != nil {
				c.Log.WithError(err).Errorf("failed to record attempt for outbox message %s", message.ID)
				return published, err
			}
			break
		}

		if err := c.OutboxRepository.MarkPublished(tx, message.ID, time.Now().UnixMilli()); err != nil {
			c.Log.WithError(err).Errorf("failed to mark outbox message %s as published", message.ID)
			return published, err
		}
		published++
	}

	if err := tx.Commit().Error; err != nil {
		c.Log.WithError(err).Error("failed to commit outbox dispatch")
		return 0, err
	}

	return published, nil
}

// Run polls the outbox on the given interval until the context is cancelled.
func (c *OutboxUseCase) Run(ctx context.Context, interval time.Duration) {
	c.Log.Infof("Starting outbox relay, polling every %s", interval)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			c.Log.Info("Stopping outbox relay")
			return
		case <-ticker.C:
			published, err := c.Dispatch(ctx)
			if err != nil {
				c.Log.WithError(err).Error("outbox dispatch failed")
			} else if published > 0 {
				c.Log.Infof("Outbox relay published %d message(s)", published)
			}
		}
	}
}
