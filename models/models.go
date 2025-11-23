package models

import (
	"database/sql/driver"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
)

// TransactionStatus represents the status of a transaction
type TransactionStatus string

const (
	TransactionStatusPending   TransactionStatus = "pending"
	TransactionStatusConfirmed TransactionStatus = "confirmed"
	TransactionStatusRolledBack TransactionStatus = "rolled_back"
)

// WalletType represents the type of wallet
type WalletType string

const (
	WalletTypeOwned    WalletType = "owned"
	WalletTypeMonitored WalletType = "monitored"
)

// Wallet represents a wallet in our system
type Wallet struct {
	ID          uuid.UUID      `json:"id" db:"id"`
	Address     string         `json:"address" db:"address"`
	PublicKey   string         `json:"public_key" db:"public_key"`
	PrivateKey  *string        `json:"private_key,omitempty" db:"private_key"`
	WalletType  WalletType     `json:"wallet_type" db:"wallet_type"`
	CreatedAt   time.Time      `json:"created_at" db:"created_at"`
	UpdatedAt   time.Time      `json:"updated_at" db:"updated_at"`
	LastSyncAt  *time.Time     `json:"last_sync_at,omitempty" db:"last_sync_at"`
}

// Transaction represents a blockchain transaction
type Transaction struct {
	ID              uuid.UUID         `json:"id" db:"id"`
	Hash            string            `json:"hash" db:"hash"`
	BlockNumber     int64             `json:"block_number" db:"block_number"`
	BlockHash       string            `json:"block_hash" db:"block_hash"`
	Timestamp       time.Time         `json:"timestamp" db:"timestamp"`
	FromAddress     string            `json:"from_address" db:"from_address"`
	ToAddress       string            `json:"to_address" db:"to_address"`
	ContractID      string            `json:"contract_id" db:"contract_id"`
	Amount          decimal.Decimal   `json:"amount" db:"amount"`
	Fee             decimal.Decimal   `json:"fee" db:"fee"`
	Status          TransactionStatus `json:"status" db:"status"`
	Confirmations   int               `json:"confirmations" db:"confirmations"`
	RequiredConfirmations int         `json:"required_confirmations" db:"required_confirmations"`
	RawData         JSONMap           `json:"raw_data" db:"raw_data"`
	CreatedAt       time.Time         `json:"created_at" db:"created_at"`
	UpdatedAt       time.Time         `json:"updated_at" db:"updated_at"`
	ConfirmedAt     *time.Time        `json:"confirmed_at,omitempty" db:"confirmed_at"`
}

// Block represents a blockchain block
type Block struct {
	ID              uuid.UUID     `json:"id" db:"id"`
	Number          int64         `json:"number" db:"number"`
	Hash            string        `json:"hash" db:"hash"`
	PreviousHash    string        `json:"previous_hash" db:"previous_hash"`
	Timestamp       time.Time     `json:"timestamp" db:"timestamp"`
	TransactionCount int           `json:"transaction_count" db:"transaction_count"`
	Status          string        `json:"status" db:"status"`
	Confirmations   int           `json:"confirmations" db:"confirmations"`
	RequiredConfirmations int      `json:"required_confirmations" db:"required_confirmations"`
	RawData         JSONMap       `json:"raw_data" db:"raw_data"`
	CreatedAt       time.Time     `json:"created_at" db:"created_at"`
	UpdatedAt       time.Time     `json:"updated_at" db:"updated_at"`
	ConfirmedAt     *time.Time    `json:"confirmed_at,omitempty" db:"confirmed_at"`
}

// Contract represents a smart contract to monitor
type Contract struct {
	ID          uuid.UUID     `json:"id" db:"id"`
	Name        string        `json:"name" db:"name"`
	Address     string        `json:"address" db:"address"`
	ContractID  string        `json:"contract_id" db:"contract_id"`
	Type        string        `json:"type" db:"type"`
	Decimals    int           `json:"decimals" db:"decimals"`
	Symbol      string        `json:"symbol" db:"symbol"`
	IsActive    bool          `json:"is_active" db:"is_active"`
	CreatedAt   time.Time     `json:"created_at" db:"created_at"`
	UpdatedAt   time.Time     `json:"updated_at" db:"updated_at"`
}

// JSONMap is a custom type for storing JSON data in the database
type JSONMap map[string]interface{}

// Value implements the driver.Valuer interface
func (j JSONMap) Value() (driver.Value, error) {
	if j == nil {
		return nil, nil
	}
	return json.Marshal(j)
}

// Scan implements the sql.Scanner interface
func (j *JSONMap) Scan(value interface{}) error {
	if value == nil {
		*j = nil
		return nil
	}

	var bytes []byte
	switch v := value.(type) {
	case []byte:
		bytes = v
	case string:
		bytes = []byte(v)
	default:
		return errors.New("cannot scan non-string value into JSONMap")
	}

	return json.Unmarshal(bytes, j)
}

// KafkaMessage represents a message sent to Kafka
type KafkaMessage struct {
	Type      string      `json:"type"`
	Timestamp time.Time   `json:"timestamp"`
	Data      interface{} `json:"data"`
}

// TransactionMessage represents a transaction event message
type TransactionMessage struct {
	TransactionID uuid.UUID         `json:"transaction_id"`
	Hash          string            `json:"hash"`
	Status        TransactionStatus `json:"status"`
	BlockNumber   int64             `json:"block_number"`
	FromAddress   string            `json:"from_address"`
	ToAddress     string            `json:"to_address"`
	ContractID    string            `json:"contract_id"`
	Amount        decimal.Decimal   `json:"amount"`
	Confirmations int               `json:"confirmations"`
}

// BlockMessage represents a block event message
type BlockMessage struct {
	BlockID       uuid.UUID `json:"block_id"`
	Number        int64     `json:"number"`
	Hash          string    `json:"hash"`
	Status        string    `json:"status"`
	Confirmations int       `json:"confirmations"`
}

// SyncStatus represents the sync status of our application
type SyncStatus struct {
	LastBlockNumber    int64     `json:"last_block_number"`
	LastBlockHash      string    `json:"last_block_hash"`
	LastSyncAt         time.Time `json:"last_sync_at"`
	IsSyncing          bool      `json:"is_syncing"`
	PendingTransactions int       `json:"pending_transactions"`
	PendingBlocks      int       `json:"pending_blocks"`
} 