package models

import (
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
)

type Transaction struct {
	ID         uuid.UUID      `gorm:"type:uuid;primaryKey" json:"id"`
	ExternalID string         `gorm:"uniqueIndex;not null" json:"external_id"`
	UserID     string         `gorm:"index;not null" json:"user_id"`
	Amount     float64        `gorm:"not null" json:"amount"`
	Currency   string         `gorm:"size:3;not null" json:"currency"`
	Type       string         `gorm:"not null" json:"type"`
	Timestamp  time.Time      `gorm:"index;not null" json:"timestamp"`
	Metadata   string         `gorm:"type:jsonb" json:"metadata,omitempty"`
	Status     string         `gorm:"default:processed" json:"status"`
	CreatedAt  time.Time      `json:"created_at"`
	UpdatedAt  time.Time      `json:"updated_at"`
	DeletedAt  gorm.DeletedAt `gorm:"index" json:"-"`
}

func (t *Transaction) BeforeCreate(tx *gorm.DB) error {
	if t.ID == uuid.Nil {
		t.ID = uuid.New()
	}
	return nil
}

type TransactionEvent struct {
	ID         string            `json:"id"`
	ExternalID string            `json:"external_id"`
	UserID     string            `json:"user_id"`
	Amount     float64           `json:"amount"`
	Currency   string            `json:"currency"`
	Type       string            `json:"type"`
	Timestamp  int64             `json:"timestamp"`
	Metadata   map[string]string `json:"metadata,omitempty"`
}
