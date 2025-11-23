package monitor

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/gfs980/app/config"
	"github.com/gfs980/app/database"
	"github.com/gfs980/app/kafka"
	"github.com/gfs980/app/models"
	"github.com/gfs980/app/tron"
	"github.com/gfs980/app/wallet"

	"github.com/go-co-op/gocron"
	"github.com/sirupsen/logrus"
	"golang.org/x/sync/semaphore"
)

type Monitor struct {
	config     *config.Config
	logger     *logrus.Logger
	repo       *database.Repository
	tronClient *tron.Client
	kafkaProd  *kafka.Producer
	walletMgr  *wallet.Manager
	scheduler  *gocron.Scheduler

	// Channels for coordination
	blockChan     chan *tron.TronBlock
	transactionChan chan *models.Transaction
	stopChan      chan struct{}

	// Worker pools
	blockWorkers    *semaphore.Weighted
	transactionWorkers *semaphore.Weighted

	// State
	monitoredAddresses []string
	activeContracts    []*models.Contract
	isRunning          bool
	mu                 sync.RWMutex
}

func NewMonitor(cfg *config.Config, logger *logrus.Logger, repo *database.Repository, 
	tronClient *tron.Client, kafkaProd *kafka.Producer, walletMgr *wallet.Manager) *Monitor {
	
	return &Monitor{
		config:     cfg,
		logger:     logger,
		repo:       repo,
		tronClient: tronClient,
		kafkaProd:  kafkaProd,
		walletMgr:  walletMgr,
		scheduler:  gocron.NewScheduler(time.UTC),
		
		blockChan:     make(chan *tron.TronBlock, cfg.App.QueueBufferSize),
		transactionChan: make(chan *models.Transaction, cfg.App.QueueBufferSize),
		stopChan:      make(chan struct{}),
		
		blockWorkers:    semaphore.NewWeighted(int64(cfg.App.WorkerPoolSize)),
		transactionWorkers: semaphore.NewWeighted(int64(cfg.App.WorkerPoolSize)),
	}
}

func (m *Monitor) Start(ctx context.Context) error {
	m.mu.Lock()
	if m.isRunning {
		m.mu.Unlock()
		return fmt.Errorf("monitor is already running")
	}
	m.isRunning = true
	m.mu.Unlock()

	m.logger.Info("Starting Tron blockchain monitor")

	// Load monitored addresses and contracts
	if err := m.loadMonitoredData(ctx); err != nil {
		return fmt.Errorf("failed to load monitored data: %w", err)
	}

	// Start WebSocket connection
	if err := m.tronClient.ConnectWebSocket(ctx); err != nil {
		return fmt.Errorf("failed to connect to Tron WebSocket: %w", err)
	}

	// Start listening for blocks
	if err := m.tronClient.ListenForBlocks(ctx, m.blockChan); err != nil {
		return fmt.Errorf("failed to start block listener: %w", err)
	}

	// Start worker goroutines
	go m.blockProcessor(ctx)
	go m.transactionProcessor(ctx)
	go m.confirmationProcessor(ctx)
	go m.rollbackProcessor(ctx)

	// Start scheduled tasks
	m.startScheduledTasks(ctx)

	m.logger.Info("Tron blockchain monitor started successfully")
	return nil
}

func (m *Monitor) Stop() error {
	m.mu.Lock()
	if !m.isRunning {
		m.mu.Unlock()
		return nil
	}
	m.isRunning = false
	m.mu.Unlock()

	m.logger.Info("Stopping Tron blockchain monitor")

	// Stop scheduler
	m.scheduler.Stop()

	// Close channels
	close(m.stopChan)
	close(m.blockChan)
	close(m.transactionChan)

	// Close WebSocket
	if err := m.tronClient.CloseWebSocket(); err != nil {
		m.logger.Errorf("Failed to close WebSocket: %v", err)
	}

	m.logger.Info("Tron blockchain monitor stopped")
	return nil
}

func (m *Monitor) loadMonitoredData(ctx context.Context) error {
	// Load wallets
	wallets, err := m.repo.GetAllWallets(ctx)
	if err != nil {
		return fmt.Errorf("failed to get wallets: %w", err)
	}

	m.mu.Lock()
	m.monitoredAddresses = m.walletMgr.GetMonitoredAddresses(wallets)
	m.mu.Unlock()

	// Load active contracts
	contracts, err := m.repo.GetActiveContracts(ctx)
	if err != nil {
		return fmt.Errorf("failed to get contracts: %w", err)
	}

	m.mu.Lock()
	m.activeContracts = contracts
	m.mu.Unlock()

	m.logger.Infof("Loaded %d monitored addresses and %d active contracts", 
		len(m.monitoredAddresses), len(m.activeContracts))
	return nil
}

func (m *Monitor) blockProcessor(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-m.stopChan:
			return
		case block := <-m.blockChan:
			if err := m.blockWorkers.Acquire(ctx, 1); err != nil {
				m.logger.Errorf("Failed to acquire block worker: %v", err)
				continue
			}

			go func(b *tron.TronBlock) {
				defer m.blockWorkers.Release(1)
				m.processBlock(ctx, b)
			}(block)
		}
	}
}

func (m *Monitor) processBlock(ctx context.Context, tronBlock *tron.TronBlock) {
	// Convert to our model
	block := m.tronClient.ConvertTronBlockToModel(tronBlock)

	// Store block in database
	if err := m.repo.CreateBlock(ctx, block); err != nil {
		m.logger.Errorf("Failed to store block %d: %v", block.Number, err)
		return
	}

	m.logger.Debugf("Processed block %d with %d transactions", block.Number, len(tronBlock.Transactions))

	// Process transactions in this block
	for _, tronTx := range tronBlock.Transactions {
		tx := m.tronClient.ConvertTronTransactionToModel(&tronTx, block.Number, block.Hash)
		
		// Check if transaction involves our monitored addresses
		m.mu.RLock()
		isRelevant := m.walletMgr.ValidateTransaction(tx, m.monitoredAddresses)
		m.mu.RUnlock()

		if isRelevant {
			// Store transaction
			if err := m.repo.CreateTransaction(ctx, tx); err != nil {
				m.logger.Errorf("Failed to store transaction %s: %v", tx.Hash, err)
				continue
			}

			// Send to transaction processor
			select {
			case m.transactionChan <- tx:
			default:
				m.logger.Warnf("Transaction channel full, dropping transaction %s", tx.Hash)
			}
		}
	}

	// Send block message to Kafka
	if err := m.kafkaProd.SendBlockMessage(ctx, block); err != nil {
		m.logger.Errorf("Failed to send block message: %v", err)
	}
}

func (m *Monitor) transactionProcessor(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-m.stopChan:
			return
		case tx := <-m.transactionChan:
			if err := m.transactionWorkers.Acquire(ctx, 1); err != nil {
				m.logger.Errorf("Failed to acquire transaction worker: %v", err)
				continue
			}

			go func(transaction *models.Transaction) {
				defer m.transactionWorkers.Release(1)
				m.processTransaction(ctx, transaction)
			}(tx)
		}
	}
}

func (m *Monitor) processTransaction(ctx context.Context, tx *models.Transaction) {
	// Send transaction message to Kafka
	if err := m.kafkaProd.SendTransactionMessage(ctx, tx); err != nil {
		m.logger.Errorf("Failed to send transaction message: %v", err)
	}

	m.logger.Infof("Processed transaction %s: %s -> %s, Amount: %s %s", 
		tx.Hash, tx.FromAddress, tx.ToAddress, tx.Amount, tx.ContractID)
}

func (m *Monitor) confirmationProcessor(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-m.stopChan:
			return
		case <-ticker.C:
			m.checkConfirmations(ctx)
		}
	}
}

func (m *Monitor) checkConfirmations(ctx context.Context) {
	// Get current block height
	currentHeight, err := m.tronClient.GetCurrentBlockHeight(ctx)
	if err != nil {
		m.logger.Errorf("Failed to get current block height: %v", err)
		return
	}

	// Check pending transactions
	pendingTxs, err := m.repo.GetPendingTransactions(ctx)
	if err != nil {
		m.logger.Errorf("Failed to get pending transactions: %v", err)
		return
	}

	for _, tx := range pendingTxs {
		confirmations := int(currentHeight - tx.BlockNumber + 1)
		
		if confirmations >= m.config.Tron.BlockConfirmation {
			// Confirm transaction
			if err := m.repo.UpdateTransactionStatus(ctx, tx.Hash, models.TransactionStatusConfirmed, confirmations); err != nil {
				m.logger.Errorf("Failed to confirm transaction %s: %v", tx.Hash, err)
				continue
			}

			// Send confirmation message
			confirmedTx, err := m.repo.GetTransactionByHash(ctx, tx.Hash)
			if err != nil {
				m.logger.Errorf("Failed to get confirmed transaction %s: %v", tx.Hash, err)
				continue
			}

			if err := m.kafkaProd.SendTransactionMessage(ctx, confirmedTx); err != nil {
				m.logger.Errorf("Failed to send transaction confirmation message: %v", err)
			}

			m.logger.Infof("Confirmed transaction %s with %d confirmations", tx.Hash, confirmations)
		} else {
			// Update confirmations count
			if err := m.repo.UpdateTransactionStatus(ctx, tx.Hash, tx.Status, confirmations); err != nil {
				m.logger.Errorf("Failed to update transaction confirmations %s: %v", tx.Hash, err)
			}
		}
	}

	// Check pending blocks
	pendingBlocks, err := m.repo.GetPendingBlocks(ctx)
	if err != nil {
		m.logger.Errorf("Failed to get pending blocks: %v", err)
		return
	}

	for _, block := range pendingBlocks {
		confirmations := int(currentHeight - block.Number + 1)
		
		if confirmations >= m.config.Tron.BlockConfirmation {
			// Confirm block
			if err := m.repo.UpdateBlockStatus(ctx, block.Number, "confirmed", confirmations); err != nil {
				m.logger.Errorf("Failed to confirm block %d: %v", block.Number, err)
				continue
			}

			// Send confirmation message
			confirmedBlock, err := m.repo.GetBlockByNumber(ctx, block.Number)
			if err != nil {
				m.logger.Errorf("Failed to get confirmed block %d: %v", block.Number, err)
				continue
			}

			if err := m.kafkaProd.SendBlockMessage(ctx, confirmedBlock); err != nil {
				m.logger.Errorf("Failed to send block confirmation message: %v", err)
			}

			m.logger.Infof("Confirmed block %d with %d confirmations", block.Number, confirmations)
		} else {
			// Update confirmations count
			if err := m.repo.UpdateBlockStatus(ctx, block.Number, block.Status, confirmations); err != nil {
				m.logger.Errorf("Failed to update block confirmations %d: %v", block.Number, err)
			}
		}
	}
}

func (m *Monitor) rollbackProcessor(ctx context.Context) {
	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-m.stopChan:
			return
		case <-ticker.C:
			m.checkForRollbacks(ctx)
		}
	}
}

func (m *Monitor) checkForRollbacks(ctx context.Context) {
	// Get last confirmed block
	lastBlock, err := m.repo.GetLastBlock(ctx)
	if err != nil {
		m.logger.Errorf("Failed to get last block: %v", err)
		return
	}

	if lastBlock == nil {
		return
	}

	// Check if the previous block hash matches
	if lastBlock.Number > 0 {
		previousBlock, err := m.repo.GetBlockByNumber(ctx, lastBlock.Number-1)
		if err != nil {
			m.logger.Errorf("Failed to get previous block %d: %v", lastBlock.Number-1, err)
			return
		}

		if previousBlock != nil && lastBlock.PreviousHash != previousBlock.Hash {
			m.logger.Warnf("Block chain inconsistency detected at block %d", lastBlock.Number)
			
			// Rollback the inconsistent block
			if err := m.repo.RollbackBlock(ctx, lastBlock.Number); err != nil {
				m.logger.Errorf("Failed to rollback block %d: %v", lastBlock.Number, err)
			} else {
				m.logger.Infof("Successfully rolled back block %d", lastBlock.Number)
			}
		}
	}
}

func (m *Monitor) startScheduledTasks(ctx context.Context) {
	// Sync monitored data every 5 minutes
	m.scheduler.Every(5).Minutes().Do(func() {
		if err := m.loadMonitoredData(ctx); err != nil {
			m.logger.Errorf("Failed to reload monitored data: %v", err)
		}
	})

	// Health check every minute
	m.scheduler.Every(1).Minute().Do(func() {
		status, err := m.repo.GetSyncStatus(ctx)
		if err != nil {
			m.logger.Errorf("Failed to get sync status: %v", err)
			return
		}

		m.logger.Infof("Sync status - Last block: %d, Pending transactions: %d, Pending blocks: %d",
			status.LastBlockNumber, status.PendingTransactions, status.PendingBlocks)
	})

	m.scheduler.StartAsync()
}

// GetSyncStatus returns the current sync status
func (m *Monitor) GetSyncStatus(ctx context.Context) (*models.SyncStatus, error) {
	return m.repo.GetSyncStatus(ctx)
}

// AddMonitoredWallet adds a new wallet to monitor
func (m *Monitor) AddMonitoredWallet(ctx context.Context, address string) error {
	wallet, err := m.walletMgr.CreateMonitoredWallet(address)
	if err != nil {
		return fmt.Errorf("failed to create monitored wallet: %w", err)
	}

	if err := m.repo.CreateWallet(ctx, wallet); err != nil {
		return fmt.Errorf("failed to store monitored wallet: %w", err)
	}

	// Reload monitored addresses
	if err := m.loadMonitoredData(ctx); err != nil {
		m.logger.Errorf("Failed to reload monitored data after adding wallet: %v", err)
	}

	m.logger.Infof("Added monitored wallet: %s", address)
	return nil
}

// GenerateWallet creates a new wallet and adds it to monitoring
func (m *Monitor) GenerateWallet(ctx context.Context) (*models.Wallet, error) {
	wallet, err := m.walletMgr.GenerateWallet()
	if err != nil {
		return nil, fmt.Errorf("failed to generate wallet: %w", err)
	}

	if err := m.repo.CreateWallet(ctx, wallet); err != nil {
		return nil, fmt.Errorf("failed to store generated wallet: %w", err)
	}

	// Reload monitored addresses
	if err := m.loadMonitoredData(ctx); err != nil {
		m.logger.Errorf("Failed to reload monitored data after generating wallet: %v", err)
	}

	m.logger.Infof("Generated and added new wallet: %s", wallet.Address)
	return wallet, nil
} 