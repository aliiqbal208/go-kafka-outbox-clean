package messaging

import (
	"github.com/IBM/sarama"
	"github.com/sirupsen/logrus"
)

// Dispatcher publishes already-serialized outbox payloads to Kafka. Unlike the
// typed producers, it works with raw bytes because the outbox stores the topic,
// key and payload that were captured when the event was enqueued.
type Dispatcher struct {
	Producer sarama.SyncProducer
	Log      *logrus.Logger
}

func NewDispatcher(producer sarama.SyncProducer, log *logrus.Logger) *Dispatcher {
	return &Dispatcher{
		Producer: producer,
		Log:      log,
	}
}

func (d *Dispatcher) Send(topic string, key string, payload []byte) error {
	message := &sarama.ProducerMessage{
		Topic: topic,
		Key:   sarama.StringEncoder(key),
		Value: sarama.ByteEncoder(payload),
	}

	partition, offset, err := d.Producer.SendMessage(message)
	if err != nil {
		d.Log.WithError(err).Errorf("failed to publish outbox message to topic %s", topic)
		return err
	}

	d.Log.Debugf("Outbox message sent to topic %s, partition %d, offset %d", topic, partition, offset)
	return nil
}
