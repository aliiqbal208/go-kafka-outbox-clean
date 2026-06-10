package main

import (
	"context"
	"go-kafka-outbox-clean/internal/config"
	"go-kafka-outbox-clean/internal/delivery/messaging"
	gateway "go-kafka-outbox-clean/internal/gateway/messaging"
	"go-kafka-outbox-clean/internal/repository"
	"go-kafka-outbox-clean/internal/usecase"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/spf13/viper"
	"gorm.io/gorm"
)

func main() {
	viperConfig := config.NewViper()
	logger := config.NewLogger(viperConfig)
	logger.Info("Starting worker service")

	db := config.NewDatabase(viperConfig, logger)
	processedRepository := repository.NewProcessedMessageRepository(logger)

	ctx, cancel := context.WithCancel(context.Background())

	go RunOutboxRelay(logger, viperConfig, db, ctx)
	go RunUserConsumer(logger, viperConfig, db, processedRepository, ctx)
	go RunContactConsumer(logger, viperConfig, db, processedRepository, ctx)
	go RunAddressConsumer(logger, viperConfig, db, processedRepository, ctx)

	terminateSignals := make(chan os.Signal, 1)
	signal.Notify(terminateSignals, syscall.SIGINT, syscall.SIGKILL, syscall.SIGTERM)

	stop := false
	for !stop {
		select {
		case s := <-terminateSignals:
			logger.Info("Got one of stop signals, shutting down worker gracefully, SIGNAL NAME :", s)
			cancel()
			stop = true
		}
	}

	time.Sleep(5 * time.Second) // wait for all consumers to finish processing
}

// RunOutboxRelay polls the outbox table and publishes pending events to Kafka.
// This is the only component that produces to the broker; the API just writes
// outbox rows in its transactions.
func RunOutboxRelay(logger *logrus.Logger, viperConfig *viper.Viper, db *gorm.DB, ctx context.Context) {
	producer := config.NewKafkaProducer(viperConfig, logger)
	if producer == nil {
		logger.Warn("Kafka producer is disabled, outbox relay will not start; events will accumulate until it is enabled")
		return
	}
	defer func() {
		if err := producer.Close(); err != nil {
			logger.WithError(err).Error("failed to close kafka producer")
		}
	}()

	outboxRepository := repository.NewOutboxRepository(logger)
	dispatcher := gateway.NewDispatcher(producer, logger)

	interval := viperConfig.GetInt("outbox.poll_interval_seconds")
	if interval <= 0 {
		interval = 5
	}
	batchSize := viperConfig.GetInt("outbox.batch_size")
	maxRetries := viperConfig.GetInt("outbox.max_retries")

	outboxUseCase := usecase.NewOutboxUseCase(db, logger, outboxRepository, dispatcher, batchSize, maxRetries)
	outboxUseCase.Run(ctx, time.Duration(interval)*time.Second)
}

func RunAddressConsumer(logger *logrus.Logger, viperConfig *viper.Viper, db *gorm.DB,
	processedRepository *repository.ProcessedMessageRepository, ctx context.Context) {
	logger.Info("setup address consumer")
	addressConsumerGroup := config.NewKafkaConsumerGroup(viperConfig, logger)
	addressHandler := messaging.NewAddressConsumer(logger)
	handler := messaging.NewIdempotentConsumer(db, processedRepository, logger, addressHandler.Consume)
	messaging.ConsumeTopic(ctx, addressConsumerGroup, "addresses", logger, handler)
}

func RunContactConsumer(logger *logrus.Logger, viperConfig *viper.Viper, db *gorm.DB,
	processedRepository *repository.ProcessedMessageRepository, ctx context.Context) {
	logger.Info("setup contact consumer")
	contactConsumerGroup := config.NewKafkaConsumerGroup(viperConfig, logger)
	contactHandler := messaging.NewContactConsumer(logger)
	handler := messaging.NewIdempotentConsumer(db, processedRepository, logger, contactHandler.Consume)
	messaging.ConsumeTopic(ctx, contactConsumerGroup, "contacts", logger, handler)
}

func RunUserConsumer(logger *logrus.Logger, viperConfig *viper.Viper, db *gorm.DB,
	processedRepository *repository.ProcessedMessageRepository, ctx context.Context) {
	logger.Info("setup user consumer")
	userConsumerGroup := config.NewKafkaConsumerGroup(viperConfig, logger)
	userHandler := messaging.NewUserConsumer(logger)
	handler := messaging.NewIdempotentConsumer(db, processedRepository, logger, userHandler.Consume)
	messaging.ConsumeTopic(ctx, userConsumerGroup, "users", logger, handler)
}
