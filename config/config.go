package config

import (
	"fmt"
	"time"

	"github.com/spf13/viper"
)

type Config struct {
	Database DatabaseConfig `mapstructure:"database"`
	Tron     TronConfig    `mapstructure:"tron"`
	Kafka    KafkaConfig   `mapstructure:"kafka"`
	App      AppConfig     `mapstructure:"app"`
}

type DatabaseConfig struct {
	Host     string `mapstructure:"host"`
	Port     int    `mapstructure:"port"`
	User     string `mapstructure:"user"`
	Password string `mapstructure:"password"`
	DBName   string `mapstructure:"dbname"`
	SSLMode  string `mapstructure:"sslmode"`
}

func (d DatabaseConfig) GetDSN() string {
	return fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=%s sslmode=%s",
		d.Host, d.Port, d.User, d.Password, d.DBName, d.SSLMode)
}

type TronConfig struct {
	APIEndpoint     string        `mapstructure:"api_endpoint"`
	WebSocketURL    string        `mapstructure:"websocket_url"`
	BlockConfirmation int         `mapstructure:"block_confirmation"`
	SyncInterval    time.Duration `mapstructure:"sync_interval"`
	MaxRetries      int           `mapstructure:"max_retries"`
	RetryDelay      time.Duration `mapstructure:"retry_delay"`
}

type KafkaConfig struct {
	Brokers         []string      `mapstructure:"brokers"`
	TopicTransactions string      `mapstructure:"topic_transactions"`
	TopicBlocks      string       `mapstructure:"topic_blocks"`
	GroupID          string       `mapstructure:"group_id"`
	MaxMessageBytes  int          `mapstructure:"max_message_bytes"`
	BatchTimeout     time.Duration `mapstructure:"batch_timeout"`
	BatchSize        int          `mapstructure:"batch_size"`
}

type AppConfig struct {
	LogLevel         string        `mapstructure:"log_level"`
	WorkerPoolSize   int           `mapstructure:"worker_pool_size"`
	QueueBufferSize  int           `mapstructure:"queue_buffer_size"`
	HealthCheckPort  int           `mapstructure:"health_check_port"`
	GracefulShutdown time.Duration `mapstructure:"graceful_shutdown"`
}

func LoadConfig(configPath string) (*Config, error) {
	viper.SetConfigFile(configPath)
	viper.AutomaticEnv()

	if err := viper.ReadInConfig(); err != nil {
		return nil, fmt.Errorf("failed to read config file: %w", err)
	}

	var config Config
	if err := viper.Unmarshal(&config); err != nil {
		return nil, fmt.Errorf("failed to unmarshal config: %w", err)
	}

	return &config, nil
}

func LoadDefaultConfig() *Config {
	return &Config{
		Database: DatabaseConfig{
			Host:     "localhost",
			Port:     5432,
			User:     "tron_monitor",
			Password: "password",
			DBName:   "tron_monitor",
			SSLMode:  "disable",
		},
		Tron: TronConfig{
			APIEndpoint:        "http://localhost:8090",
			WebSocketURL:       "ws://localhost:8091",
			BlockConfirmation:  10,
			SyncInterval:       5 * time.Second,
			MaxRetries:         3,
			RetryDelay:         1 * time.Second,
		},
		Kafka: KafkaConfig{
			Brokers:           []string{"localhost:9092"},
			TopicTransactions: "tron-transactions",
			TopicBlocks:       "tron-blocks",
			GroupID:           "github.com/gfs980/app-group",
			MaxMessageBytes:   1048576,
			BatchTimeout:      100 * time.Millisecond,
			BatchSize:         100,
		},
		App: AppConfig{
			LogLevel:         "info",
			WorkerPoolSize:   10,
			QueueBufferSize:  1000,
			HealthCheckPort:  8080,
			GracefulShutdown: 30 * time.Second,
		},
	}
} 