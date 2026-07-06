package dedup

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

const dedupKeyPrefix = "dedup:tx:"
const dedupTTL = 24 * time.Hour

type Store struct {
	client *redis.Client
}

func NewStore(addr string, db int) *Store {
	return &Store{
		client: redis.NewClient(&redis.Options{
			Addr: addr,
			DB:   db,
		}),
	}
}

func (s *Store) Client() *redis.Client {
	return s.client
}

func (s *Store) IsDuplicate(ctx context.Context, externalID string) (bool, error) {
	key := dedupKeyPrefix + externalID
	set, err := s.client.SetNX(ctx, key, "1", dedupTTL).Result()
	if err != nil {
		return false, fmt.Errorf("dedup check: %w", err)
	}
	return !set, nil
}

func (s *Store) Ping(ctx context.Context) error {
	return s.client.Ping(ctx).Err()
}

func (s *Store) Close() error {
	return s.client.Close()
}
