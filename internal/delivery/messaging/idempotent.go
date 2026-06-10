package messaging

import (
	"go-kafka-outbox-clean/internal/repository"

	"github.com/IBM/sarama"
	"github.com/sirupsen/logrus"
	"gorm.io/gorm"
)

// MessageHandler processes a decoded Kafka message using the provided transaction.
// Any database writes it performs commit atomically with the processed-message
// record, giving an exactly-once effect even when Kafka redelivers the message.
type MessageHandler func(tx *gorm.DB, message *sarama.ConsumerMessage) error

// NewIdempotentConsumer wraps a business handler so each Kafka message is handled at
// most once. It checks the processed_messages table, runs the handler, and records the
// message as processed -- all in one transaction. A redelivered message is skipped.
func NewIdempotentConsumer(db *gorm.DB, repo *repository.ProcessedMessageRepository,
	log *logrus.Logger, handler MessageHandler) ConsumerHandler {
	return func(message *sarama.ConsumerMessage) error {
		tx := db.Begin()
		defer tx.Rollback()

		processed, err := repo.IsProcessed(tx, message.Topic, message.Partition, message.Offset)
		if err != nil {
			log.WithError(err).Error("failed to check processed message")
			return err
		}
		if processed {
			log.Debugf("Skipping already processed message topic=%s partition=%d offset=%d",
				message.Topic, message.Partition, message.Offset)
			return nil
		}

		if err := handler(tx, message); err != nil {
			return err
		}

		if err := repo.MarkProcessed(tx, message.Topic, message.Partition, message.Offset); err != nil {
			log.WithError(err).Error("failed to record processed message")
			return err
		}

		return tx.Commit().Error
	}
}
