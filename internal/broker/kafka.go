package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/eventplatform/microservices/internal/models"
	"github.com/segmentio/kafka-go"
)

type Producer struct {
	writer *kafka.Writer
	topic  string
}

func NewProducer(brokers []string, topic string) *Producer {
	return &Producer{
		topic: topic,
		writer: &kafka.Writer{
			Addr:         kafka.TCP(brokers...),
			Topic:        topic,
			Balancer:     &kafka.LeastBytes{},
			RequiredAcks: kafka.RequireAll,
			Async:        false,
			BatchTimeout: 10 * time.Millisecond,
		},
	}
}

func (p *Producer) Publish(ctx context.Context, event models.TransactionEvent) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}

	msg := kafka.Message{
		Key:   []byte(event.ExternalID),
		Value: payload,
		Time:  time.Now().UTC(),
	}

	if err := p.writer.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("write kafka message: %w", err)
	}
	return nil
}

func (p *Producer) Close() error {
	return p.writer.Close()
}

type Consumer struct {
	reader *kafka.Reader
}

func NewConsumer(brokers []string, topic, groupID string) *Consumer {
	return &Consumer{
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers:        brokers,
			Topic:          topic,
			GroupID:        groupID,
			MinBytes:       1,
			MaxBytes:       10e6,
			CommitInterval: time.Second,
			StartOffset:    kafka.LastOffset,
		}),
	}
}

func (c *Consumer) Fetch(ctx context.Context) (models.TransactionEvent, error) {
	msg, err := c.reader.FetchMessage(ctx)
	if err != nil {
		return models.TransactionEvent{}, err
	}

	var event models.TransactionEvent
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		_ = c.reader.CommitMessages(ctx, msg)
		return models.TransactionEvent{}, fmt.Errorf("unmarshal event: %w", err)
	}

	if err := c.reader.CommitMessages(ctx, msg); err != nil {
		return event, fmt.Errorf("commit message: %w", err)
	}
	return event, nil
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}
