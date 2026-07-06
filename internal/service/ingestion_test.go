package service

import (
	"testing"

	"github.com/eventplatform/microservices/internal/models"
)

func TestValidateEvent(t *testing.T) {
	valid := models.TransactionEvent{
		ExternalID: "ext-001",
		UserID:     "user-1",
		Amount:     99.99,
		Currency:   "USD",
		Type:       "purchase",
	}
	if err := validateEvent(valid); err != nil {
		t.Fatalf("expected valid event, got %v", err)
	}

	cases := []struct {
		name  string
		event models.TransactionEvent
	}{
		{"missing external_id", models.TransactionEvent{UserID: "u", Amount: 1, Currency: "USD", Type: "t"}},
		{"missing user_id", models.TransactionEvent{ExternalID: "e", Amount: 1, Currency: "USD", Type: "t"}},
		{"zero amount", models.TransactionEvent{ExternalID: "e", UserID: "u", Amount: 0, Currency: "USD", Type: "t"}},
		{"bad currency", models.TransactionEvent{ExternalID: "e", UserID: "u", Amount: 1, Currency: "US", Type: "t"}},
		{"missing type", models.TransactionEvent{ExternalID: "e", UserID: "u", Amount: 1, Currency: "USD"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateEvent(tc.event); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}
