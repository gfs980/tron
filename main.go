package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/sirupsen/logrus"
	"go.uber.org/fx"
	"github.com/gfs980/app/config"
	"github.com/gfs980/app/database"
	"github.com/gfs980/app/kafka"
	"github.com/gfs980/app/monitor"
	"github.com/gfs980/app/tron"
	"github.com/gfs980/app/wallet"
)

type Application struct {
	config  *config.Config
	logger  *logrus.Logger
	monitor *monitor.Monitor
	server  *http.Server
}

func main() {
	app := fx.New(
		fx.Provide(
			provideConfig,
			provideLogger,
			provideDatabase,
			provideTronClient,
			provideKafkaProducer,
			provideWalletManager,
			provideMonitor,
		),
		fx.Invoke(startApplication),
	)

	app.Run()
}

func provideConfig() (*config.Config, error) {
	configPath := os.Getenv("CONFIG_PATH")
	if configPath == "" {
		configPath = "config/config.yaml"
	}

	cfg, err := config.LoadConfig(configPath)
	if err != nil {
		// Use default config if file not found
		cfg = config.LoadDefaultConfig()
	}

	return cfg, nil
}

func provideLogger() *logrus.Logger {
	logger := logrus.New()
	logger.SetFormatter(&logrus.JSONFormatter{})
	logger.SetOutput(os.Stdout)
	
	// Set log level from environment or default to info
	logLevel := os.Getenv("LOG_LEVEL")
	if logLevel == "" {
		logLevel = "info"
	}
	
	level, err := logrus.ParseLevel(logLevel)
	if err != nil {
		level = logrus.InfoLevel
	}
	logger.SetLevel(level)

	return logger
}

func provideDatabase(cfg *config.Config, logger *logrus.Logger) (*database.Repository, error) {
	repo, err := database.NewRepository(&cfg.Database)
	if err != nil {
		logger.Errorf("Failed to initialize database: %v", err)
		return nil, err
	}
	logger.Info("Database connection established")
	return repo, nil
}

func provideTronClient(cfg *config.Config, logger *logrus.Logger) *tron.Client {
	client := tron.NewClient(&cfg.Tron, logger)
	logger.Info("Tron client initialized")
	return client
}

func provideKafkaProducer(cfg *config.Config, logger *logrus.Logger) *kafka.Producer {
	producer := kafka.NewProducer(&cfg.Kafka, logger)
	logger.Info("Kafka producer initialized")
	return producer
}

func provideWalletManager(logger *logrus.Logger) *wallet.Manager {
	manager := wallet.NewManager(logger)
	logger.Info("Wallet manager initialized")
	return manager
}

func provideMonitor(cfg *config.Config, logger *logrus.Logger, repo *database.Repository,
	tronClient *tron.Client, kafkaProd *kafka.Producer, walletMgr *wallet.Manager) *monitor.Monitor {
	
	mon := monitor.NewMonitor(cfg, logger, repo, tronClient, kafkaProd, walletMgr)
	logger.Info("Monitor initialized")
	return mon
}

func startApplication(lifecycle fx.Lifecycle, cfg *config.Config, logger *logrus.Logger,
	mon *monitor.Monitor) {
	
	app := &Application{
		config:  cfg,
		logger:  logger,
		monitor: mon,
	}

	// Start health check server
	app.server = &http.Server{
		Addr:    fmt.Sprintf(":%d", cfg.App.HealthCheckPort),
		Handler: app.createHealthHandler(),
	}

	lifecycle.Append(fx.Hook{
		OnStart: func(ctx context.Context) error {
			logger.Info("Starting Tron blockchain monitor application")

			// Start the monitor
			if err := mon.Start(ctx); err != nil {
				logger.Errorf("Failed to start monitor: %v", err)
				return err
			}

			// Start health check server
			go func() {
				if err := app.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
					logger.Errorf("Health check server error: %v", err)
				}
			}()

			logger.Info("Application started successfully")
			return nil
		},
		OnStop: func(ctx context.Context) error {
			logger.Info("Stopping Tron blockchain monitor application")

			// Stop the monitor
			if err := mon.Stop(); err != nil {
				logger.Errorf("Failed to stop monitor: %v", err)
			}

			// Stop health check server
			shutdownCtx, cancel := context.WithTimeout(ctx, cfg.App.GracefulShutdown)
			defer cancel()

			if err := app.server.Shutdown(shutdownCtx); err != nil {
				logger.Errorf("Failed to shutdown health check server: %v", err)
			}

			logger.Info("Application stopped successfully")
			return nil
		},
	})

	// Handle graceful shutdown
	go func() {
		sigChan := make(chan os.Signal, 1)
		signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
		<-sigChan

		logger.Info("Received shutdown signal")
		lifecycle.Stop(context.Background())
	}()
}

func (app *Application) createHealthHandler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		
		// Get sync status
		status, err := app.monitor.GetSyncStatus(ctx)
		if err != nil {
			http.Error(w, "Health check failed", http.StatusInternalServerError)
			return
		}

		response := map[string]interface{}{
			"status": "healthy",
			"timestamp": time.Now().Unix(),
			"sync_status": status,
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		
		// Simple JSON response (in production, use proper JSON encoder)
		fmt.Fprintf(w, `{"status":"healthy","timestamp":%d,"sync_status":{"last_block_number":%d,"pending_transactions":%d,"pending_blocks":%d}}`,
			response["timestamp"], status.LastBlockNumber, status.PendingTransactions, status.PendingBlocks)
	})

	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		
		status, err := app.monitor.GetSyncStatus(ctx)
		if err != nil {
			http.Error(w, "Metrics unavailable", http.StatusInternalServerError)
			return
		}

		// Prometheus-style metrics
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusOK)
		
		fmt.Fprintf(w, `# HELP tron_last_block_number Last processed block number
# TYPE tron_last_block_number gauge
tron_last_block_number %d

# HELP tron_pending_transactions Number of pending transactions
# TYPE tron_pending_transactions gauge
tron_pending_transactions %d

# HELP tron_pending_blocks Number of pending blocks
# TYPE tron_pending_blocks gauge
tron_pending_blocks %d

# HELP tron_sync_timestamp Last sync timestamp
# TYPE tron_sync_timestamp gauge
tron_sync_timestamp %d
`,
			status.LastBlockNumber,
			status.PendingTransactions,
			status.PendingBlocks,
			status.LastSyncAt.Unix())
	})

	return mux
} 