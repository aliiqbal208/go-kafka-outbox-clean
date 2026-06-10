package repository

import (
	"go-kafka-outbox-clean/internal/entity"

	"github.com/sirupsen/logrus"
	"gorm.io/gorm"
)

type ProcessedMessageRepository struct {
	Repository[entity.ProcessedMessage]
	Log *logrus.Logger
}

func NewProcessedMessageRepository(log *logrus.Logger) *ProcessedMessageRepository {
	return &ProcessedMessageRepository{
		Log: log,
	}
}

// IsProcessed reports whether the given Kafka message has already been handled.
// "offset" is quoted because it is a reserved word in PostgreSQL.
func (r *ProcessedMessageRepository) IsProcessed(db *gorm.DB, topic string, partition int32, offset int64) (bool, error) {
	var count int64
	err := db.Model(&entity.ProcessedMessage{}).
		Where(`topic = ? AND partition = ? AND "offset" = ?`, topic, partition, offset).
		Count(&count).Error
	return count > 0, err
}

func (r *ProcessedMessageRepository) MarkProcessed(db *gorm.DB, topic string, partition int32, offset int64) error {
	return r.Create(db, &entity.ProcessedMessage{
		Topic:     topic,
		Partition: partition,
		Offset:    offset,
	})
}
