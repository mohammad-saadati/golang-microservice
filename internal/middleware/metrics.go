package middleware

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"
)

var (
	httpRequestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "http_requests_total",
			Help: "Total number of HTTP requests",
		},
		[]string{"method", "path", "status"},
	)

	httpRequestDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "http_request_duration_seconds",
			Help:    "HTTP request duration in seconds",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"method", "path"},
	)

	httpErrorsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "http_errors_total",
			Help: "Total number of HTTP errors",
		},
		[]string{"method", "path", "status"},
	)

	kafkaMessagesPublished = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "kafka_messages_published_total",
			Help: "Total Kafka messages published",
		},
	)

	kafkaMessagesConsumed = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "kafka_messages_consumed_total",
			Help: "Total Kafka messages consumed",
		},
	)

	transactionsProcessed = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "transactions_processed_total",
			Help: "Total transactions processed by outcome",
		},
		[]string{"outcome"},
	)

	dbPoolOpenConnections = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "db_pool_open_connections",
			Help: "Number of open database connections",
		},
	)

	dbPoolInUseConnections = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "db_pool_in_use_connections",
			Help: "Number of database connections in use",
		},
	)
)

func Metrics() gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()

		duration := time.Since(start).Seconds()
		status := strconv.Itoa(c.Writer.Status())
		path := c.FullPath()
		if path == "" {
			path = c.Request.URL.Path
		}

		httpRequestsTotal.WithLabelValues(c.Request.Method, path, status).Inc()
		httpRequestDuration.WithLabelValues(c.Request.Method, path).Observe(duration)

		if c.Writer.Status() >= 400 {
			httpErrorsTotal.WithLabelValues(c.Request.Method, path, status).Inc()
		}
	}
}

func IncKafkaPublished() {
	kafkaMessagesPublished.Inc()
}

func IncKafkaConsumed() {
	kafkaMessagesConsumed.Inc()
}

func IncTransactionOutcome(outcome string) {
	transactionsProcessed.WithLabelValues(outcome).Inc()
}

func UpdateDBPoolStats(open, inUse int) {
	dbPoolOpenConnections.Set(float64(open))
	dbPoolInUseConnections.Set(float64(inUse))
}

// TokenBucket implements a distributed rate limiter using Redis.
type TokenBucket struct {
	client *redis.Client
	rps    int
	burst  int
	prefix string
}

func NewTokenBucket(client *redis.Client, rps, burst int) *TokenBucket {
	return &TokenBucket{
		client: client,
		rps:    rps,
		burst:  burst,
		prefix: "ratelimit:",
	}
}

const rateLimitScript = `
local key = KEYS[1]
local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local now = tonumber(ARGV[3])

local data = redis.call('HMGET', key, 'tokens', 'last')
local tokens = tonumber(data[1])
local last = tonumber(data[2])

if tokens == nil then
  tokens = burst
  last = now
end

local elapsed = math.max(0, now - last)
tokens = math.min(burst, tokens + elapsed * rate)

if tokens < 1 then
  redis.call('HMSET', key, 'tokens', tokens, 'last', now)
  redis.call('EXPIRE', key, math.ceil(burst / rate) + 1)
  return 0
end

tokens = tokens - 1
redis.call('HMSET', key, 'tokens', tokens, 'last', now)
redis.call('EXPIRE', key, math.ceil(burst / rate) + 1)
return 1
`

func (tb *TokenBucket) Allow(ctx context.Context, key string) (bool, error) {
	now := float64(time.Now().UnixNano()) / 1e9
	result, err := tb.client.Eval(ctx, rateLimitScript, []string{tb.prefix + key},
		tb.rps, tb.burst, now).Int()
	if err != nil {
		return false, err
	}
	return result == 1, nil
}

func (tb *TokenBucket) Middleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		key := c.ClientIP()
		if userID := c.GetHeader("X-User-ID"); userID != "" {
			key = "user:" + userID
		}

		allowed, err := tb.Allow(c.Request.Context(), key)
		if err != nil {
			c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"error": "rate limiter unavailable"})
			return
		}
		if !allowed {
			c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{"error": "rate limit exceeded"})
			return
		}
		c.Next()
	}
}
