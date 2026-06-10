package messaging

import (
	"encoding/json"
	"go-kafka-outbox-clean/internal/model"

	"github.com/IBM/sarama"
	"github.com/sirupsen/logrus"
	"gorm.io/gorm"
)

type AddressConsumer struct {
	Log *logrus.Logger
}

func NewAddressConsumer(log *logrus.Logger) *AddressConsumer {
	return &AddressConsumer{
		Log: log,
	}
}

// Consume handles an address event. tx is available for database writes that must
// commit atomically with the processed-message record (see NewIdempotentConsumer).
func (c AddressConsumer) Consume(tx *gorm.DB, message *sarama.ConsumerMessage) error {
	addressEvent := new(model.AddressEvent)
	if err := json.Unmarshal(message.Value, addressEvent); err != nil {
		c.Log.WithError(err).Error("error unmarshalling address event")
		return err
	}

	// TODO process event
	c.Log.Infof("Received topic addresses with event: %v from partition %d", addressEvent, message.Partition)
	return nil
}
