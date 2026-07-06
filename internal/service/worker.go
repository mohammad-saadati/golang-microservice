package service

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/eventplatform/microservices/internal/broker"
	"github.com/eventplatform/microservices/internal/dedup"
	"github.com/eventplatform/microservices/internal/handler"
	"github.com/eventplatform/microservices/internal/middleware"
	"github.com/eventplatform/microservices/internal/models"
	"github.com/eventplatform/microservices/internal/repository"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
)

type WorkerService struct {
	consumer   *broker.Consumer
	dedup      *dedup.Store
	repo       *repository.TransactionRepository
	hub        *handler.Hub
	poolSize   int
	jobCh      chan models.TransactionEvent
	wg         sync.WaitGroup
	cancelFunc context.CancelFunc
}

func NewWorkerService(
	consumer *broker.Consumer,
	dedupStore *dedup.Store,
	repo *repository.TransactionRepository,
	hub *handler.Hub,
	poolSize int,
) *WorkerService {
	return &WorkerService{
		consumer: consumer,
		dedup:    dedupStore,
		repo:     repo,
		hub:      hub,
		poolSize: poolSize,
		jobCh:    make(chan models.TransactionEvent, poolSize*2),
	}
}

func (w *WorkerService) Start(ctx context.Context) {
	ctx, w.cancelFunc = context.WithCancel(ctx)

	for i := 0; i < w.poolSize; i++ {
		w.wg.Add(1)
		go w.worker(ctx, i)
	}

	w.wg.Add(1)
	go w.poll(ctx)

	go w.reportDBStats(ctx)
}

func (w *WorkerService) poll(ctx context.Context) {
	defer w.wg.Done()

	for {
		select {
		case <-ctx.Done():
			return
		default:
			event, err := w.consumer.Fetch(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				slog.Warn("fetch message failed", "error", err)
				time.Sleep(time.Second)
				continue
			}

			middleware.IncKafkaConsumed()

			select {
			case w.jobCh <- event:
			case <-ctx.Done():
				return
			}
		}
	}
}

func (w *WorkerService) worker(ctx context.Context, id int) {
	defer w.wg.Done()

	for {
		select {
		case <-ctx.Done():
			return
		case event, ok := <-w.jobCh:
			if !ok {
				return
			}
			w.process(ctx, event)
		}
	}
}

func (w *WorkerService) process(ctx context.Context, event models.TransactionEvent) {
	tracer := otel.Tracer("worker")
	ctx, span := tracer.Start(ctx, "WorkerService.Process")
	defer span.End()

	span.SetAttributes(attribute.String("transaction.external_id", event.ExternalID))

	dup, err := w.dedup.IsDuplicate(ctx, event.ExternalID)
	if err != nil {
		span.RecordError(err)
		slog.Error("dedup check failed", "error", err, "external_id", event.ExternalID)
		middleware.IncTransactionOutcome("dedup_error")
		return
	}
	if dup {
		middleware.IncTransactionOutcome("duplicate")
		return
	}

	tx, err := w.repo.Save(ctx, event)
	if err != nil {
		span.RecordError(err)
		slog.Error("persist failed", "error", err, "external_id", event.ExternalID)
		middleware.IncTransactionOutcome("persist_error")
		return
	}

	middleware.IncTransactionOutcome("success")

	if w.hub != nil {
		w.hub.Broadcast(map[string]any{
			"type":        "transaction.processed",
			"id":          tx.ID.String(),
			"external_id": tx.ExternalID,
			"user_id":     tx.UserID,
			"amount":      tx.Amount,
			"currency":    tx.Currency,
			"status":      tx.Status,
		})
	}
}

func (w *WorkerService) reportDBStats(ctx context.Context) {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sqlDB, err := w.repo.DB().DB()
			if err != nil {
				continue
			}
			stats := sqlDB.Stats()
			middleware.UpdateDBPoolStats(stats.OpenConnections, stats.InUse)
		}
	}
}

func (w *WorkerService) Shutdown() {
	if w.cancelFunc != nil {
		w.cancelFunc()
	}
	w.wg.Wait()
}

func (w *WorkerService) Stats(ctx context.Context) (int64, error) {
	return w.repo.Count(ctx)
}

func (w *WorkerService) Repo() *repository.TransactionRepository {
	return w.repo
}

func (w *WorkerService) Dedup() *dedup.Store {
	return w.dedup
}

func ValidateWorkerEvent(event models.TransactionEvent) error {
	return validateEvent(event)
}

func (w *WorkerService) ProcessOne(ctx context.Context, event models.TransactionEvent) error {
	if err := ValidateWorkerEvent(event); err != nil {
		return fmt.Errorf("validation: %w", err)
	}
	w.process(ctx, event)
	return nil
}
