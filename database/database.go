package database

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/gfs980/app/config"
	"github.com/gfs980/app/models"
)

type Repository struct {
	db *sql.DB
}

func NewRepository(cfg *config.DatabaseConfig) (*Repository, error) {
	db, err := sql.Open("postgres", cfg.GetDSN())
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %w", err)
	}

	// Test the connection
	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}

	// Set connection pool settings
	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(5 * time.Minute)

	return &Repository{db: db}, nil
}

func (r *Repository) Close() error {
	return r.db.Close()
}

// Wallet operations
func (r *Repository) CreateWallet(ctx context.Context, wallet *models.Wallet) error {
	query := `
		INSERT INTO wallets (id, address, public_key, private_key, wallet_type, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
	`
	_, err := r.db.ExecContext(ctx, query,
		wallet.ID, wallet.Address, wallet.PublicKey, wallet.PrivateKey,
		wallet.WalletType, wallet.CreatedAt, wallet.UpdatedAt)
	return err
}

func (r *Repository) GetWalletByAddress(ctx context.Context, address string) (*models.Wallet, error) {
	query := `
		SELECT id, address, public_key, private_key, wallet_type, created_at, updated_at, last_sync_at
		FROM wallets WHERE address = $1
	`
	wallet := &models.Wallet{}
	err := r.db.QueryRowContext(ctx, query, address).Scan(
		&wallet.ID, &wallet.Address, &wallet.PublicKey, &wallet.PrivateKey,
		&wallet.WalletType, &wallet.CreatedAt, &wallet.UpdatedAt, &wallet.LastSyncAt)
	if err != nil {
		return nil, err
	}
	return wallet, nil
}

func (r *Repository) GetAllWallets(ctx context.Context) ([]*models.Wallet, error) {
	query := `
		SELECT id, address, public_key, private_key, wallet_type, created_at, updated_at, last_sync_at
		FROM wallets ORDER BY created_at
	`
	rows, err := r.db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var wallets []*models.Wallet
	for rows.Next() {
		wallet := &models.Wallet{}
		err := rows.Scan(
			&wallet.ID, &wallet.Address, &wallet.PublicKey, &wallet.PrivateKey,
			&wallet.WalletType, &wallet.CreatedAt, &wallet.UpdatedAt, &wallet.LastSyncAt)
		if err != nil {
			return nil, err
		}
		wallets = append(wallets, wallet)
	}
	return wallets, nil
}

func (r *Repository) UpdateWalletLastSync(ctx context.Context, address string, lastSyncAt time.Time) error {
	query := `UPDATE wallets SET last_sync_at = $1 WHERE address = $2`
	_, err := r.db.ExecContext(ctx, query, lastSyncAt, address)
	return err
}

// Transaction operations
func (r *Repository) CreateTransaction(ctx context.Context, tx *models.Transaction) error {
	query := `
		INSERT INTO transactions (id, hash, block_number, block_hash, timestamp, from_address, to_address,
			contract_id, amount, fee, status, confirmations, required_confirmations, raw_data, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
	`
	_, err := r.db.ExecContext(ctx, query,
		tx.ID, tx.Hash, tx.BlockNumber, tx.BlockHash, tx.Timestamp,
		tx.FromAddress, tx.ToAddress, tx.ContractID, tx.Amount, tx.Fee,
		tx.Status, tx.Confirmations, tx.RequiredConfirmations, tx.RawData,
		tx.CreatedAt, tx.UpdatedAt)
	return err
}

func (r *Repository) GetTransactionByHash(ctx context.Context, hash string) (*models.Transaction, error) {
	query := `
		SELECT id, hash, block_number, block_hash, timestamp, from_address, to_address,
			contract_id, amount, fee, status, confirmations, required_confirmations, raw_data,
			created_at, updated_at, confirmed_at
		FROM transactions WHERE hash = $1
	`
	tx := &models.Transaction{}
	err := r.db.QueryRowContext(ctx, query, hash).Scan(
		&tx.ID, &tx.Hash, &tx.BlockNumber, &tx.BlockHash, &tx.Timestamp,
		&tx.FromAddress, &tx.ToAddress, &tx.ContractID, &tx.Amount, &tx.Fee,
		&tx.Status, &tx.Confirmations, &tx.RequiredConfirmations, &tx.RawData,
		&tx.CreatedAt, &tx.UpdatedAt, &tx.ConfirmedAt)
	if err != nil {
		return nil, err
	}
	return tx, nil
}

func (r *Repository) UpdateTransactionStatus(ctx context.Context, hash string, status models.TransactionStatus, confirmations int) error {
	query := `
		UPDATE transactions 
		SET status = $1, confirmations = $2, updated_at = $3, confirmed_at = CASE 
			WHEN $1 = 'confirmed' THEN $3 
			ELSE confirmed_at 
		END
		WHERE hash = $4
	`
	_, err := r.db.ExecContext(ctx, query, status, confirmations, time.Now(), hash)
	return err
}

func (r *Repository) GetPendingTransactions(ctx context.Context) ([]*models.Transaction, error) {
	query := `
		SELECT id, hash, block_number, block_hash, timestamp, from_address, to_address,
			contract_id, amount, fee, status, confirmations, required_confirmations, raw_data,
			created_at, updated_at, confirmed_at
		FROM transactions WHERE status = 'pending' ORDER BY timestamp
	`
	rows, err := r.db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var transactions []*models.Transaction
	for rows.Next() {
		tx := &models.Transaction{}
		err := rows.Scan(
			&tx.ID, &tx.Hash, &tx.BlockNumber, &tx.BlockHash, &tx.Timestamp,
			&tx.FromAddress, &tx.ToAddress, &tx.ContractID, &tx.Amount, &tx.Fee,
			&tx.Status, &tx.Confirmations, &tx.RequiredConfirmations, &tx.RawData,
			&tx.CreatedAt, &tx.UpdatedAt, &tx.ConfirmedAt)
		if err != nil {
			return nil, err
		}
		transactions = append(transactions, tx)
	}
	return transactions, nil
}

func (r *Repository) GetTransactionsByAddress(ctx context.Context, address string) ([]*models.Transaction, error) {
	query := `
		SELECT id, hash, block_number, block_hash, timestamp, from_address, to_address,
			contract_id, amount, fee, status, confirmations, required_confirmations, raw_data,
			created_at, updated_at, confirmed_at
		FROM transactions 
		WHERE from_address = $1 OR to_address = $1 
		ORDER BY timestamp DESC
	`
	rows, err := r.db.QueryContext(ctx, query, address)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var transactions []*models.Transaction
	for rows.Next() {
		tx := &models.Transaction{}
		err := rows.Scan(
			&tx.ID, &tx.Hash, &tx.BlockNumber, &tx.BlockHash, &tx.Timestamp,
			&tx.FromAddress, &tx.ToAddress, &tx.ContractID, &tx.Amount, &tx.Fee,
			&tx.Status, &tx.Confirmations, &tx.RequiredConfirmations, &tx.RawData,
			&tx.CreatedAt, &tx.UpdatedAt, &tx.ConfirmedAt)
		if err != nil {
			return nil, err
		}
		transactions = append(transactions, tx)
	}
	return transactions, nil
}

// Block operations
func (r *Repository) CreateBlock(ctx context.Context, block *models.Block) error {
	query := `
		INSERT INTO blocks (id, number, hash, previous_hash, timestamp, transaction_count,
			status, confirmations, required_confirmations, raw_data, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
	`
	_, err := r.db.ExecContext(ctx, query,
		block.ID, block.Number, block.Hash, block.PreviousHash, block.Timestamp,
		block.TransactionCount, block.Status, block.Confirmations, block.RequiredConfirmations,
		block.RawData, block.CreatedAt, block.UpdatedAt)
	return err
}

func (r *Repository) GetBlockByNumber(ctx context.Context, number int64) (*models.Block, error) {
	query := `
		SELECT id, number, hash, previous_hash, timestamp, transaction_count,
			status, confirmations, required_confirmations, raw_data, created_at, updated_at, confirmed_at
		FROM blocks WHERE number = $1
	`
	block := &models.Block{}
	err := r.db.QueryRowContext(ctx, query, number).Scan(
		&block.ID, &block.Number, &block.Hash, &block.PreviousHash, &block.Timestamp,
		&block.TransactionCount, &block.Status, &block.Confirmations, &block.RequiredConfirmations,
		&block.RawData, &block.CreatedAt, &block.UpdatedAt, &block.ConfirmedAt)
	if err != nil {
		return nil, err
	}
	return block, nil
}

func (r *Repository) GetLastBlock(ctx context.Context) (*models.Block, error) {
	query := `
		SELECT id, number, hash, previous_hash, timestamp, transaction_count,
			status, confirmations, required_confirmations, raw_data, created_at, updated_at, confirmed_at
		FROM blocks ORDER BY number DESC LIMIT 1
	`
	block := &models.Block{}
	err := r.db.QueryRowContext(ctx, query).Scan(
		&block.ID, &block.Number, &block.Hash, &block.PreviousHash, &block.Timestamp,
		&block.TransactionCount, &block.Status, &block.Confirmations, &block.RequiredConfirmations,
		&block.RawData, &block.CreatedAt, &block.UpdatedAt, &block.ConfirmedAt)
	if err != nil {
		return nil, err
	}
	return block, nil
}

func (r *Repository) UpdateBlockStatus(ctx context.Context, number int64, status string, confirmations int) error {
	query := `
		UPDATE blocks 
		SET status = $1, confirmations = $2, updated_at = $3, confirmed_at = CASE 
			WHEN $1 = 'confirmed' THEN $3 
			ELSE confirmed_at 
		END
		WHERE number = $4
	`
	_, err := r.db.ExecContext(ctx, query, status, confirmations, time.Now(), number)
	return err
}

func (r *Repository) GetPendingBlocks(ctx context.Context) ([]*models.Block, error) {
	query := `
		SELECT id, number, hash, previous_hash, timestamp, transaction_count,
			status, confirmations, required_confirmations, raw_data, created_at, updated_at, confirmed_at
		FROM blocks WHERE status = 'pending' ORDER BY number
	`
	rows, err := r.db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var blocks []*models.Block
	for rows.Next() {
		block := &models.Block{}
		err := rows.Scan(
			&block.ID, &block.Number, &block.Hash, &block.PreviousHash, &block.Timestamp,
			&block.TransactionCount, &block.Status, &block.Confirmations, &block.RequiredConfirmations,
			&block.RawData, &block.CreatedAt, &block.UpdatedAt, &block.ConfirmedAt)
		if err != nil {
			return nil, err
		}
		blocks = append(blocks, block)
	}
	return blocks, nil
}

// Contract operations
func (r *Repository) GetActiveContracts(ctx context.Context) ([]*models.Contract, error) {
	query := `
		SELECT id, name, address, contract_id, type, decimals, symbol, is_active, created_at, updated_at
		FROM contracts WHERE is_active = true
	`
	rows, err := r.db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var contracts []*models.Contract
	for rows.Next() {
		contract := &models.Contract{}
		err := rows.Scan(
			&contract.ID, &contract.Name, &contract.Address, &contract.ContractID,
			&contract.Type, &contract.Decimals, &contract.Symbol, &contract.IsActive,
			&contract.CreatedAt, &contract.UpdatedAt)
		if err != nil {
			return nil, err
		}
		contracts = append(contracts, contract)
	}
	return contracts, nil
}

func (r *Repository) GetContractByID(ctx context.Context, contractID string) (*models.Contract, error) {
	query := `
		SELECT id, name, address, contract_id, type, decimals, symbol, is_active, created_at, updated_at
		FROM contracts WHERE contract_id = $1
	`
	contract := &models.Contract{}
	err := r.db.QueryRowContext(ctx, query, contractID).Scan(
		&contract.ID, &contract.Name, &contract.Address, &contract.ContractID,
		&contract.Type, &contract.Decimals, &contract.Symbol, &contract.IsActive,
		&contract.CreatedAt, &contract.UpdatedAt)
	if err != nil {
		return nil, err
	}
	return contract, nil
}

// Rollback operations
func (r *Repository) RollbackBlock(ctx context.Context, blockNumber int64) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// Delete transactions from this block
	_, err = tx.ExecContext(ctx, "DELETE FROM transactions WHERE block_number = $1", blockNumber)
	if err != nil {
		return err
	}

	// Update block status to rolled_back
	_, err = tx.ExecContext(ctx, "UPDATE blocks SET status = 'rolled_back' WHERE number = $1", blockNumber)
	if err != nil {
		return err
	}

	return tx.Commit()
}

// Statistics
func (r *Repository) GetSyncStatus(ctx context.Context) (*models.SyncStatus, error) {
	status := &models.SyncStatus{}

	// Get last block
	lastBlock, err := r.GetLastBlock(ctx)
	if err != nil && err != sql.ErrNoRows {
		return nil, err
	}
	if lastBlock != nil {
		status.LastBlockNumber = lastBlock.Number
		status.LastBlockHash = lastBlock.Hash
		status.LastSyncAt = lastBlock.UpdatedAt
	}

	// Count pending transactions
	var pendingTxCount int
	err = r.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM transactions WHERE status = 'pending'").Scan(&pendingTxCount)
	if err != nil {
		return nil, err
	}
	status.PendingTransactions = pendingTxCount

	// Count pending blocks
	var pendingBlockCount int
	err = r.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM blocks WHERE status = 'pending'").Scan(&pendingBlockCount)
	if err != nil {
		return nil, err
	}
	status.PendingBlocks = pendingBlockCount

	return status, nil
} 