package handler

import (
	"net/http"
	"time"

	"github.com/eventplatform/microservices/internal/models"
	"github.com/eventplatform/microservices/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

type HTTPHandler struct {
	ingestion *service.IngestionService
}

func NewHTTPHandler(ingestion *service.IngestionService) *HTTPHandler {
	return &HTTPHandler{ingestion: ingestion}
}

type ingestRequest struct {
	ExternalID string            `json:"external_id" binding:"required"`
	UserID     string            `json:"user_id" binding:"required"`
	Amount     float64           `json:"amount" binding:"required"`
	Currency   string            `json:"currency" binding:"required,len=3"`
	Type       string            `json:"type" binding:"required"`
	Timestamp  int64             `json:"timestamp"`
	Metadata   map[string]string `json:"metadata"`
}

func (h *HTTPHandler) IngestTransaction(c *gin.Context) {
	var req ingestRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	if req.Timestamp == 0 {
		req.Timestamp = time.Now().UnixMilli()
	}

	event := models.TransactionEvent{
		ID:         uuid.New().String(),
		ExternalID: req.ExternalID,
		UserID:     req.UserID,
		Amount:     req.Amount,
		Currency:   req.Currency,
		Type:       req.Type,
		Timestamp:  req.Timestamp,
		Metadata:   req.Metadata,
	}

	id, err := h.ingestion.Ingest(c.Request.Context(), event)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusAccepted, gin.H{"id": id, "status": "accepted"})
}

func (h *HTTPHandler) IngestBatch(c *gin.Context) {
	var reqs []ingestRequest
	if err := c.ShouldBindJSON(&reqs); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	accepted, rejected := 0, 0
	for _, req := range reqs {
		if req.Timestamp == 0 {
			req.Timestamp = time.Now().UnixMilli()
		}
		event := models.TransactionEvent{
			ID:         uuid.New().String(),
			ExternalID: req.ExternalID,
			UserID:     req.UserID,
			Amount:     req.Amount,
			Currency:   req.Currency,
			Type:       req.Type,
			Timestamp:  req.Timestamp,
			Metadata:   req.Metadata,
		}
		if _, err := h.ingestion.Ingest(c.Request.Context(), event); err != nil {
			rejected++
		} else {
			accepted++
		}
	}

	c.JSON(http.StatusAccepted, gin.H{"accepted": accepted, "rejected": rejected})
}
