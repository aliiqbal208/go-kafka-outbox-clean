package entity

// ProcessedMessage records a Kafka message that a consumer has already handled.
// The (topic, partition, offset) tuple is globally unique per Kafka, so writing
// this row in the same transaction as the consumer's work makes redelivery a no-op.
type ProcessedMessage struct {
	Topic       string `gorm:"column:topic;primaryKey"`
	Partition   int32  `gorm:"column:partition;primaryKey"`
	Offset      int64  `gorm:"column:offset;primaryKey"`
	ProcessedAt int64  `gorm:"column:processed_at;autoCreateTime:milli"`
}

func (m *ProcessedMessage) TableName() string {
	return "processed_messages"
}
