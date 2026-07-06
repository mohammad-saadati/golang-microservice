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
	"github.com/eventplatform/microservices/internal/grpcserver"
	"github.com/eventplatform/microservices/internal/handler"
	"github.com/eventplatform/microservices/internal/health"
	"github.com/eventplatform/microservices/internal/middleware"
	"github.com/eventplatform/microservices/internal/service"
	"github.com/eventplatform/microservices/internal/telemetry"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})))

	cfg := config.Load("ingestion-service")
	ctx := context.Background()

	shutdownTracer, err := telemetry.InitTracer(ctx, cfg.ServiceName, cfg.OTLPEndpoint)
	if err != nil {
		slog.Warn("tracing disabled", "error", err)
		shutdownTracer = func(context.Context) error { return nil }
	}

	producer := broker.NewProducer(cfg.KafkaBrokers, cfg.KafkaTopic)
	defer producer.Close()

	ingestionSvc := service.NewIngestionService(producer)
	httpHandler := handler.NewHTTPHandler(ingestionSvc)
	grpcSrv := grpcserver.New(ingestionSvc)

	redisStore := dedup.NewStore(cfg.RedisAddr, cfg.RedisDB)
	defer redisStore.Close()

	rateLimiter := middleware.NewTokenBucket(redisStore.Client(), cfg.RateLimitRPS, cfg.RateLimitBurst)

	healthReg := health.NewRegistry()
	healthReg.Register("redis", redisStore.Ping)

	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	router.Use(gin.Recovery())
	router.Use(otelgin.Middleware(cfg.ServiceName))
	router.Use(middleware.Metrics())
	router.Use(rateLimiter.Middleware())

	router.GET("/healthz", healthReg.LivenessHandler())
	router.GET("/readyz", healthReg.ReadinessHandler())
	router.POST("/api/v1/transactions", httpHandler.IngestTransaction)
	router.POST("/api/v1/transactions/batch", httpHandler.IngestBatch)

	httpServer := &http.Server{
		Addr:         ":" + cfg.HTTPPort,
		Handler:      router,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	metricsServer := &http.Server{
		Addr:    ":" + cfg.MetricsPort,
		Handler: promhttp.Handler(),
	}

	grpcServer, err := grpcserver.ListenAndServe(":"+cfg.GRPCPort, grpcSrv)
	if err != nil {
		slog.Error("grpc server failed", "error", err)
		os.Exit(1)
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

	slog.Info("grpc server listening", "port", cfg.GRPCPort)

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	slog.Info("shutting down ingestion service")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()

	grpcServer.GracefulStop()
	_ = httpServer.Shutdown(shutdownCtx)
	_ = metricsServer.Shutdown(shutdownCtx)
	_ = shutdownTracer(shutdownCtx)

	slog.Info("ingestion service stopped")
}
