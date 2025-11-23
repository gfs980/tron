package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/gfs980/app/config"
	"github.com/gfs980/app/models"

	"github.com/segmentio/kafka-go"
	"github.com/sirupsen/logrus"
)

type Producer struct {
	transactionWriter *kafka.Writer
	blockWriter       *kafka.Writer
	logger            *logrus.Logger
	config            *config.KafkaConfig
}

func NewProducer(cfg *config.KafkaConfig, logger *logrus.Logger) *Producer {
	transactionWriter := &kafka.Writer{
		Addr:         kafka.TCP(cfg.Brokers...),
		Topic:        cfg.TopicTransactions,
		Balancer:     &kafka.LeastBytes{},
		MaxAttempts:  3,
		BatchSize:    cfg.BatchSize,
		BatchTimeout: cfg.BatchTimeout,
		RequiredAcks: kafka.RequireOne,
		Async:        true,
	}

	blockWriter := &kafka.Writer{
		Addr:         kafka.TCP(cfg.Brokers...),
		Topic:        cfg.TopicBlocks,
		Balancer:     &kafka.LeastBytes{},
		MaxAttempts:  3,
		BatchSize:    cfg.BatchSize,
		BatchTimeout: cfg.BatchTimeout,
		RequiredAcks: kafka.RequireOne,
		Async:        true,
	}

	return &Producer{
		transactionWriter: transactionWriter,
		blockWriter:       blockWriter,
		logger:            logger,
		config:            cfg,
	}
}

func (p *Producer) Close() error {
	if err := p.transactionWriter.Close(); err != nil {
		p.logger.Errorf("Failed to close transaction writer: %v", err)
	}
	if err := p.blockWriter.Close(); err != nil {
		p.logger.Errorf("Failed to close block writer: %v", err)
	}
	return nil
}

func (p *Producer) SendTransactionMessage(ctx context.Context, tx *models.Transaction) error {
	message := models.TransactionMessage{
		TransactionID: tx.ID,
		Hash:          tx.Hash,
		Status:        tx.Status,
		BlockNumber:   tx.BlockNumber,
		FromAddress:   tx.FromAddress,
		ToAddress:     tx.ToAddress,
		ContractID:    tx.ContractID,
		Amount:        tx.Amount,
		Confirmations: tx.Confirmations,
	}

	kafkaMessage := models.KafkaMessage{
		Type:      "transaction",
		Timestamp: time.Now(),
		Data:      message,
	}

	messageBytes, err := json.Marshal(kafkaMessage)
	if err != nil {
		return fmt.Errorf("failed to marshal transaction message: %w", err)
	}

	err = p.transactionWriter.WriteMessages(ctx, kafka.Message{
		Key:   []byte(tx.Hash),
		Value: messageBytes,
	})

	if err != nil {
		p.logger.Errorf("Failed to send transaction message: %v", err)
		return fmt.Errorf("failed to send transaction message: %w", err)
	}

	p.logger.Debugf("Sent transaction message for hash: %s", tx.Hash)
	return nil
}

func (p *Producer) SendBlockMessage(ctx context.Context, block *models.Block) error {
	message := models.BlockMessage{
		BlockID:       block.ID,
		Number:        block.Number,
		Hash:          block.Hash,
		Status:        block.Status,
		Confirmations: block.Confirmations,
	}

	kafkaMessage := models.KafkaMessage{
		Type:      "block",
		Timestamp: time.Now(),
		Data:      message,
	}

	messageBytes, err := json.Marshal(kafkaMessage)
	if err != nil {
		return fmt.Errorf("failed to marshal block message: %w", err)
	}

	err = p.blockWriter.WriteMessages(ctx, kafka.Message{
		Key:   []byte(fmt.Sprintf("%d", block.Number)),
		Value: messageBytes,
	})

	if err != nil {
		p.logger.Errorf("Failed to send block message: %v", err)
		return fmt.Errorf("failed to send block message: %w", err)
	}

	p.logger.Debugf("Sent block message for number: %d", block.Number)
	return nil
}

func (p *Producer) SendBatchTransactionMessages(ctx context.Context, transactions []*models.Transaction) error {
	if len(transactions) == 0 {
		return nil
	}

	messages := make([]kafka.Message, 0, len(transactions))
	
	for _, tx := range transactions {
		message := models.TransactionMessage{
			TransactionID: tx.ID,
			Hash:          tx.Hash,
			Status:        tx.Status,
			BlockNumber:   tx.BlockNumber,
			FromAddress:   tx.FromAddress,
			ToAddress:     tx.ToAddress,
			ContractID:    tx.ContractID,
			Amount:        tx.Amount,
			Confirmations: tx.Confirmations,
		}

		kafkaMessage := models.KafkaMessage{
			Type:      "transaction_batch",
			Timestamp: time.Now(),
			Data:      message,
		}

		messageBytes, err := json.Marshal(kafkaMessage)
		if err != nil {
			p.logger.Errorf("Failed to marshal transaction message for hash %s: %v", tx.Hash, err)
			continue
		}

		messages = append(messages, kafka.Message{
			Key:   []byte(tx.Hash),
			Value: messageBytes,
		})
	}

	if len(messages) > 0 {
		err := p.transactionWriter.WriteMessages(ctx, messages...)
		if err != nil {
			p.logger.Errorf("Failed to send batch transaction messages: %v", err)
			return fmt.Errorf("failed to send batch transaction messages: %w", err)
		}
		p.logger.Debugf("Sent batch of %d transaction messages", len(messages))
	}

	return nil
}

func (p *Producer) SendBatchBlockMessages(ctx context.Context, blocks []*models.Block) error {
	if len(blocks) == 0 {
		return nil
	}

	messages := make([]kafka.Message, 0, len(blocks))
	
	for _, block := range blocks {
		message := models.BlockMessage{
			BlockID:       block.ID,
			Number:        block.Number,
			Hash:          block.Hash,
			Status:        block.Status,
			Confirmations: block.Confirmations,
		}

		kafkaMessage := models.KafkaMessage{
			Type:      "block_batch",
			Timestamp: time.Now(),
			Data:      message,
		}

		messageBytes, err := json.Marshal(kafkaMessage)
		if err != nil {
			p.logger.Errorf("Failed to marshal block message for number %d: %v", block.Number, err)
			continue
		}

		messages = append(messages, kafka.Message{
			Key:   []byte(fmt.Sprintf("%d", block.Number)),
			Value: messageBytes,
		})
	}

	if len(messages) > 0 {
		err := p.blockWriter.WriteMessages(ctx, messages...)
		if err != nil {
			p.logger.Errorf("Failed to send batch block messages: %v", err)
			return fmt.Errorf("failed to send batch block messages: %w", err)
		}
		p.logger.Debugf("Sent batch of %d block messages", len(messages))
	}

	return nil
} 