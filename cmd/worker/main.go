package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/eventplatform/microservices/internal/broker"
	"github.com/eventplatform/microservices/internal/config"
	"github.com/eventplatform/microservices/internal/dedup"
	"github.com/eventplatform/microservices/internal/handler"
	"github.com/eventplatform/microservices/internal/health"
	"github.com/eventplatform/microservices/internal/repository"
	"github.com/eventplatform/microservices/internal/service"
	"github.com/eventplatform/microservices/internal/telemetry"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})))

	cfg := config.Load("worker-service")
	ctx := context.Background()

	shutdownTracer, err := telemetry.InitTracer(ctx, cfg.ServiceName, cfg.OTLPEndpoint)
	if err != nil {
		slog.Warn("tracing disabled", "error", err)
		shutdownTracer = func(context.Context) error { return nil }
	}

	consumer := broker.NewConsumer(cfg.KafkaBrokers, cfg.KafkaTopic, cfg.KafkaGroupID)
	defer consumer.Close()

	dedupStore := dedup.NewStore(cfg.RedisAddr, cfg.RedisDB)
	defer dedupStore.Close()

	repo, err := repository.NewTransactionRepository(cfg.PostgresDSN)
	if err != nil {
		slog.Error("database connection failed", "error", err)
		os.Exit(1)
	}
	defer repo.Close()

	hub := handler.NewHub()
	workerSvc := service.NewWorkerService(consumer, dedupStore, repo, hub, cfg.WorkerPoolSize)
	workerSvc.Start(ctx)

	healthReg := health.NewRegistry()
	healthReg.Register("postgres", repo.Ping)
	healthReg.Register("redis", dedupStore.Ping)

	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	router.Use(gin.Recovery())

	router.GET("/healthz", healthReg.LivenessHandler())
	router.GET("/readyz", healthReg.ReadinessHandler())
	router.GET("/ws", func(c *gin.Context) {
		hub.ServeWS(c.Writer, c.Request)
	})
	router.GET("/api/v1/stats", func(c *gin.Context) {
		count, err := workerSvc.Stats(c.Request.Context())
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{
			"transactions_total": count,
			"ws_clients":         hub.ClientCount(),
		})
	})

	httpServer := &http.Server{
		Addr:         ":" + cfg.HTTPPort,
		Handler:      router,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	metricsServer := &http.Server{
		Addr:    ":" + cfg.MetricsPort,
		Handler: promhttp.Handler(),
	}

	go func() {
		slog.Info("http server listening", "port", cfg.HTTPPort)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("http server error", "error", err)
		}
	}()

	go func() {
		slog.Info("metrics server listening", "port", cfg.MetricsPort)
		if err := metricsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("metrics server error", "error", err)
		}
	}()

	slog.Info("worker pool started", "size", cfg.WorkerPoolSize)

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	slog.Info("shutting down worker service")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()

	workerSvc.Shutdown()
	_ = httpServer.Shutdown(shutdownCtx)
	_ = metricsServer.Shutdown(shutdownCtx)
	_ = shutdownTracer(shutdownCtx)

	slog.Info("worker service stopped")
}
