package repository

import (
	"encoding/json"
	"go-kafka-outbox-clean/internal/entity"
	"go-kafka-outbox-clean/internal/model"

	"github.com/google/uuid"
	"github.com/sirupsen/logrus"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type OutboxRepository struct {
	Repository[entity.OutboxMessage]
	Log *logrus.Logger
}

func NewOutboxRepository(log *logrus.Logger) *OutboxRepository {
	return &OutboxRepository{
		Log: log,
	}
}

// Enqueue serializes an event and stores it as a pending outbox message. It must
// be called with the same transaction as the business change so both commit together.
func (r *OutboxRepository) Enqueue(tx *gorm.DB, topic string, event model.Event) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}

	message := &entity.OutboxMessage{
		ID:       uuid.NewString(),
		Topic:    topic,
		EventKey: event.GetId(),
		Payload:  string(payload),
		Status:   entity.OutboxStatusPending,
	}

	return r.Create(tx, message)
}

// FindPending returns the oldest pending messages and locks them for the current
// transaction. SKIP LOCKED lets multiple relay instances poll concurrently without
// publishing the same message twice.
func (r *OutboxRepository) FindPending(tx *gorm.DB, limit int) ([]entity.OutboxMessage, error) {
	var messages []entity.OutboxMessage
	err := tx.Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}).
		Where("status = ?", entity.OutboxStatusPending).
		Order("created_at asc").
		Limit(limit).
		Find(&messages).Error
	return messages, err
}

func (r *OutboxRepository) MarkPublished(tx *gorm.DB, id string, publishedAt int64) error {
	return tx.Model(&entity.OutboxMessage{}).
		Where("id = ?", id).
		Updates(map[string]any{
			"status":       entity.OutboxStatusPublished,
			"published_at": publishedAt,
		}).Error
}

// MarkFailedAttempt records a failed publish but keeps the message PENDING so it is
// retried on the next poll.
func (r *OutboxRepository) MarkFailedAttempt(tx *gorm.DB, id string, retryCount int, lastError string) error {
	return tx.Model(&entity.OutboxMessage{}).
		Where("id = ?", id).
		Updates(map[string]any{
			"retry_count": retryCount,
			"last_error":  lastError,
		}).Error
}

// MarkDeadLettered moves a message to FAILED after too many attempts so it stops
// blocking the queue. FAILED messages are excluded from FindPending.
func (r *OutboxRepository) MarkDeadLettered(tx *gorm.DB, id string, retryCount int, lastError string) error {
	return tx.Model(&entity.OutboxMessage{}).
		Where("id = ?", id).
		Updates(map[string]any{
			"status":      entity.OutboxStatusFailed,
			"retry_count": retryCount,
			"last_error":  lastError,
		}).Error
}
