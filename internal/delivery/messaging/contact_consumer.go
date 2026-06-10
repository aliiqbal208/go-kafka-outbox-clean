package messaging

import (
	"encoding/json"
	"go-kafka-outbox-clean/internal/model"

	"github.com/IBM/sarama"
	"github.com/sirupsen/logrus"
	"gorm.io/gorm"
)

type ContactConsumer struct {
	Log *logrus.Logger
}

func NewContactConsumer(log *logrus.Logger) *ContactConsumer {
	return &ContactConsumer{
		Log: log,
	}
}

// Consume handles a contact event. tx is available for database writes that must
// commit atomically with the processed-message record (see NewIdempotentConsumer).
func (c ContactConsumer) Consume(tx *gorm.DB, message *sarama.ConsumerMessage) error {
	ContactEvent := new(model.ContactEvent)
	if err := json.Unmarshal(message.Value, ContactEvent); err != nil {
		c.Log.WithError(err).Error("error unmarshalling Contact event")
		return err
	}

	// TODO process event
	c.Log.Infof("Received topic contacts with event: %v from partition %d", ContactEvent, message.Partition)
	return nil
}
