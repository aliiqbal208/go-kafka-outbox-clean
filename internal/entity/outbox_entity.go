package entity

const (
	OutboxStatusPending   = "PENDING"
	OutboxStatusPublished = "PUBLISHED"
	OutboxStatusFailed    = "FAILED" // dead-lettered after too many publish attempts
)

// OutboxMessage is a struct that represents a row in the transactional outbox.
// It is written in the same database transaction as the business change, so the
// change and the intent to publish an event commit atomically.
type OutboxMessage struct {
	ID          string `gorm:"column:id;primaryKey"`
	Topic       string `gorm:"column:topic"`
	EventKey    string `gorm:"column:event_key"`
	Payload     string `gorm:"column:payload"`
	Status      string `gorm:"column:status"`
	RetryCount  int    `gorm:"column:retry_count"`
	LastError   string `gorm:"column:last_error"`
	CreatedAt   int64  `gorm:"column:created_at;autoCreateTime:milli"`
	PublishedAt *int64 `gorm:"column:published_at"`
}

func (m *OutboxMessage) TableName() string {
	return "outbox_messages"
}
