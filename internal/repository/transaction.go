package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/eventplatform/microservices/internal/models"
	"github.com/google/uuid"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type TransactionRepository struct {
	db *gorm.DB
}

func NewTransactionRepository(dsn string) (*TransactionRepository, error) {
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Warn),
	})
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}

	sqlDB, err := db.DB()
	if err != nil {
		return nil, err
	}
	sqlDB.SetMaxOpenConns(25)
	sqlDB.SetMaxIdleConns(10)
	sqlDB.SetConnMaxLifetime(time.Hour)

	if err := db.AutoMigrate(&models.Transaction{}); err != nil {
		return nil, fmt.Errorf("migrate: %w", err)
	}

	return &TransactionRepository{db: db}, nil
}

func (r *TransactionRepository) DB() *gorm.DB {
	return r.db
}

func (r *TransactionRepository) Save(ctx context.Context, event models.TransactionEvent) (*models.Transaction, error) {
	meta, _ := json.Marshal(event.Metadata)

	tx := &models.Transaction{
		ID:         uuid.New(),
		ExternalID: event.ExternalID,
		UserID:     event.UserID,
		Amount:     event.Amount,
		Currency:   event.Currency,
		Type:       event.Type,
		Timestamp:  time.UnixMilli(event.Timestamp),
		Metadata:   string(meta),
		Status:     "processed",
	}

	if err := r.db.WithContext(ctx).Create(tx).Error; err != nil {
		return nil, fmt.Errorf("insert transaction: %w", err)
	}
	return tx, nil
}

func (r *TransactionRepository) Count(ctx context.Context) (int64, error) {
	var count int64
	err := r.db.WithContext(ctx).Model(&models.Transaction{}).Count(&count).Error
	return count, err
}

func (r *TransactionRepository) Ping(ctx context.Context) error {
	sqlDB, err := r.db.DB()
	if err != nil {
		return err
	}
	return sqlDB.PingContext(ctx)
}

func (r *TransactionRepository) Close() error {
	sqlDB, err := r.db.DB()
	if err != nil {
		return err
	}
	return sqlDB.Close()
}
