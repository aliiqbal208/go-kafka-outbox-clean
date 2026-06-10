package config

import (
	"go-kafka-outbox-clean/internal/delivery/http"
	"go-kafka-outbox-clean/internal/delivery/http/middleware"
	"go-kafka-outbox-clean/internal/delivery/http/route"
	"go-kafka-outbox-clean/internal/repository"
	"go-kafka-outbox-clean/internal/usecase"

	"github.com/go-playground/validator/v10"
	"github.com/gofiber/fiber/v2"
	"github.com/sirupsen/logrus"
	"github.com/spf13/viper"
	"gorm.io/gorm"
)

type BootstrapConfig struct {
	DB       *gorm.DB
	App      *fiber.App
	Log      *logrus.Logger
	Validate *validator.Validate
	Config   *viper.Viper
}

func Bootstrap(config *BootstrapConfig) {
	// setup repositories
	userRepository := repository.NewUserRepository(config.Log)
	contactRepository := repository.NewContactRepository(config.Log)
	addressRepository := repository.NewAddressRepository(config.Log)
	outboxRepository := repository.NewOutboxRepository(config.Log)

	// setup use cases
	// Events are written to the outbox in the same transaction as the change.
	// The worker's outbox relay publishes them to Kafka, so the API never talks
	// to the broker directly.
	userUseCase := usecase.NewUserUseCase(config.DB, config.Log, config.Validate, userRepository, outboxRepository)
	contactUseCase := usecase.NewContactUseCase(config.DB, config.Log, config.Validate, contactRepository, outboxRepository)
	addressUseCase := usecase.NewAddressUseCase(config.DB, config.Log, config.Validate, contactRepository, addressRepository, outboxRepository)

	// setup controller
	userController := http.NewUserController(userUseCase, config.Log)
	contactController := http.NewContactController(contactUseCase, config.Log)
	addressController := http.NewAddressController(addressUseCase, config.Log)

	// setup middleware
	authMiddleware := middleware.NewAuth(userUseCase)

	routeConfig := route.RouteConfig{
		App:               config.App,
		UserController:    userController,
		ContactController: contactController,
		AddressController: addressController,
		AuthMiddleware:    authMiddleware,
	}
	routeConfig.Setup()
}
