package service

import (
	"context"
	"fmt"

	transactionv1 "github.com/eventplatform/microservices/api/proto/transaction/v1"
	"github.com/eventplatform/microservices/internal/broker"
	"github.com/eventplatform/microservices/internal/middleware"
	"github.com/eventplatform/microservices/internal/models"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
)

type IngestionService struct {
	producer *broker.Producer
}

func NewIngestionService(producer *broker.Producer) *IngestionService {
	return &IngestionService{producer: producer}
}

func (s *IngestionService) Ingest(ctx context.Context, event models.TransactionEvent) (string, error) {
	tracer := otel.Tracer("ingestion")
	ctx, span := tracer.Start(ctx, "IngestionService.Ingest")
	defer span.End()

	span.SetAttributes(
		attribute.String("transaction.external_id", event.ExternalID),
		attribute.String("transaction.user_id", event.UserID),
	)

	if err := validateEvent(event); err != nil {
		span.RecordError(err)
		return "", err
	}

	if err := s.producer.Publish(ctx, event); err != nil {
		span.RecordError(err)
		return "", fmt.Errorf("publish to broker: %w", err)
	}

	middleware.IncKafkaPublished()
	return event.ID, nil
}

func validateEvent(event models.TransactionEvent) error {
	if event.ExternalID == "" {
		return fmt.Errorf("external_id is required")
	}
	if event.UserID == "" {
		return fmt.Errorf("user_id is required")
	}
	if event.Amount <= 0 {
		return fmt.Errorf("amount must be positive")
	}
	if len(event.Currency) != 3 {
		return fmt.Errorf("currency must be 3 characters")
	}
	if event.Type == "" {
		return fmt.Errorf("type is required")
	}
	return nil
}

func EventFromProto(tx *transactionv1.Transaction) models.TransactionEvent {
	return models.TransactionEvent{
		ID:         tx.GetId(),
		ExternalID: tx.GetExternalId(),
		UserID:     tx.GetUserId(),
		Amount:     tx.GetAmount(),
		Currency:   tx.GetCurrency(),
		Type:       tx.GetType(),
		Timestamp:  tx.GetTimestamp(),
		Metadata:   tx.GetMetadata(),
	}
}
