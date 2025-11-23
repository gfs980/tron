package tron

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/gfs980/app/config"
	"github.com/gfs980/app/models"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/shopspring/decimal"
	"github.com/sirupsen/logrus"
)

type Client struct {
	apiEndpoint     string
	websocketURL    string
	httpClient      *http.Client
	wsConn          *websocket.Conn
	logger          *logrus.Logger
	blockConfirmation int
}

type TronBlock struct {
	BlockHeader struct {
		RawData struct {
			Number    int64  `json:"number"`
			Timestamp int64  `json:"timestamp"`
			WitnessSignature []byte `json:"witnessSignature"`
			ParentHash []byte `json:"parentHash"`
		} `json:"raw_data"`
		WitnessSignature []byte `json:"witness_signature"`
	} `json:"block_header"`
	Transactions []TronTransaction `json:"transactions"`
}

type TronTransaction struct {
	TxID    string `json:"txID"`
	RawData struct {
		Contract []struct {
			Type string `json:"type"`
			Parameter struct {
				Value struct {
					Amount       int64  `json:"amount,omitempty"`
					OwnerAddress string `json:"owner_address,omitempty"`
					ToAddress    string `json:"to_address,omitempty"`
					ContractAddress string `json:"contract_address,omitempty"`
					Data         string `json:"data,omitempty"`
				} `json:"value"`
			} `json:"parameter"`
		} `json:"contract"`
		RefBlockHash []byte `json:"ref_block_hash"`
		RefBlockBytes []byte `json:"ref_block_bytes"`
		Expiration   int64  `json:"expiration"`
		Timestamp    int64  `json:"timestamp"`
	} `json:"raw_data"`
	RawDataHex string `json:"raw_data_hex"`
	Signature  []string `json:"signature"`
	Ret        []struct {
		ContractRet string `json:"contractRet"`
	} `json:"ret"`
}

type TronAPIResponse struct {
	Data []TronBlock `json:"data"`
	Success bool `json:"success"`
}

func NewClient(cfg *config.TronConfig, logger *logrus.Logger) *Client {
	return &Client{
		apiEndpoint:     cfg.APIEndpoint,
		websocketURL:    cfg.WebSocketURL,
		httpClient:      &http.Client{Timeout: 30 * time.Second},
		logger:          logger,
		blockConfirmation: cfg.BlockConfirmation,
	}
}

func (c *Client) ConnectWebSocket(ctx context.Context) error {
	dialer := websocket.Dialer{
		HandshakeTimeout: 10 * time.Second,
	}

	conn, _, err := dialer.DialContext(ctx, c.websocketURL, nil)
	if err != nil {
		return fmt.Errorf("failed to connect to websocket: %w", err)
	}

	c.wsConn = conn
	c.logger.Info("Connected to Tron WebSocket")
	return nil
}

func (c *Client) CloseWebSocket() error {
	if c.wsConn != nil {
		return c.wsConn.Close()
	}
	return nil
}

func (c *Client) GetLatestBlock(ctx context.Context) (*TronBlock, error) {
	url := fmt.Sprintf("%s/wallet/getnowblock", c.apiEndpoint)
	
	resp, err := c.httpClient.Get(url)
	if err != nil {
		return nil, fmt.Errorf("failed to get latest block: %w", err)
	}
	defer resp.Body.Close()

	var block TronBlock
	if err := json.NewDecoder(resp.Body).Decode(&block); err != nil {
		return nil, fmt.Errorf("failed to decode block response: %w", err)
	}

	return &block, nil
}

func (c *Client) GetBlockByNumber(ctx context.Context, number int64) (*TronBlock, error) {
	url := fmt.Sprintf("%s/wallet/getblockbynum", c.apiEndpoint)
	
	reqBody := map[string]interface{}{
		"num": number,
	}

	reqBytes, err := json.Marshal(reqBody)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %w", err)
	}

	resp, err := c.httpClient.Post(url, "application/json", bytes.NewReader(reqBytes))
	if err != nil {
		return nil, fmt.Errorf("failed to get block by number: %w", err)
	}
	defer resp.Body.Close()

	var block TronBlock
	if err := json.NewDecoder(resp.Body).Decode(&block); err != nil {
		return nil, fmt.Errorf("failed to decode block response: %w", err)
	}

	return &block, nil
}

func (c *Client) GetTransactionInfo(ctx context.Context, txID string) (*TronTransaction, error) {
	url := fmt.Sprintf("%s/wallet/gettransactioninfobyid", c.apiEndpoint)
	
	reqBody := map[string]string{
		"value": txID,
	}

	reqBytes, err := json.Marshal(reqBody)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %w", err)
	}

	resp, err := c.httpClient.Post(url, "application/json", bytes.NewReader(reqBytes))
	if err != nil {
		return nil, fmt.Errorf("failed to get transaction info: %w", err)
	}
	defer resp.Body.Close()

	var tx TronTransaction
	if err := json.NewDecoder(resp.Body).Decode(&tx); err != nil {
		return nil, fmt.Errorf("failed to decode transaction response: %w", err)
	}

	return &tx, nil
}

func (c *Client) ListenForBlocks(ctx context.Context, blockChan chan<- *TronBlock) error {
	if c.wsConn == nil {
		return fmt.Errorf("websocket not connected")
	}

	// Subscribe to new blocks
	subscribeMsg := map[string]interface{}{
		"type": "subscribe",
		"topic": "newBlock",
	}

	if err := c.wsConn.WriteJSON(subscribeMsg); err != nil {
		return fmt.Errorf("failed to subscribe to blocks: %w", err)
	}

	go func() {
		defer close(blockChan)
		
		for {
			select {
			case <-ctx.Done():
				return
			default:
				var msg map[string]interface{}
				if err := c.wsConn.ReadJSON(&msg); err != nil {
					c.logger.Errorf("Failed to read websocket message: %v", err)
					continue
				}

				if msg["type"] == "newBlock" {
					blockData, ok := msg["data"].(map[string]interface{})
					if !ok {
						c.logger.Warn("Invalid block data format")
						continue
					}

					blockBytes, err := json.Marshal(blockData)
					if err != nil {
						c.logger.Errorf("Failed to marshal block data: %v", err)
						continue
					}

					var block TronBlock
					if err := json.Unmarshal(blockBytes, &block); err != nil {
						c.logger.Errorf("Failed to unmarshal block: %v", err)
						continue
					}

					select {
					case blockChan <- &block:
					case <-ctx.Done():
						return
					}
				}
			}
		}
	}()

	return nil
}

func (c *Client) ConvertTronBlockToModel(tronBlock *TronBlock) *models.Block {
	// Convert byte arrays to hex strings for hash
	hashHex := fmt.Sprintf("%x", tronBlock.BlockHeader.RawData.ParentHash)
	previousHashHex := fmt.Sprintf("%x", tronBlock.BlockHeader.RawData.ParentHash)
	
	block := &models.Block{
		ID:          uuid.New(),
		Number:      tronBlock.BlockHeader.RawData.Number,
		Hash:        hashHex,
		PreviousHash: previousHashHex,
		Timestamp:   time.Unix(tronBlock.BlockHeader.RawData.Timestamp/1000, 0),
		TransactionCount: len(tronBlock.Transactions),
		Status:      "pending",
		Confirmations: 0,
		RequiredConfirmations: c.blockConfirmation,
		RawData:     models.JSONMap{"raw": tronBlock},
		CreatedAt:   time.Now(),
		UpdatedAt:   time.Now(),
	}

	return block
}

func (c *Client) ConvertTronTransactionToModel(tronTx *TronTransaction, blockNumber int64, blockHash string) *models.Transaction {
	// Extract transaction details
	var fromAddress, toAddress, contractID string
	var amount decimal.Decimal

	for _, contract := range tronTx.RawData.Contract {
		switch contract.Type {
		case "TransferContract":
			fromAddress = contract.Parameter.Value.OwnerAddress
			toAddress = contract.Parameter.Value.ToAddress
			amount = decimal.NewFromInt(contract.Parameter.Value.Amount)
			contractID = "TRX" // Native TRX
		case "TriggerSmartContract":
			fromAddress = contract.Parameter.Value.OwnerAddress
			toAddress = contract.Parameter.Value.ContractAddress
			contractID = contract.Parameter.Value.ContractAddress
			// Parse amount from data field for smart contracts
			amount = decimal.Zero // Will be parsed from data
		}
	}

	// Convert addresses from hex to base58 if needed
	if fromAddress != "" && len(fromAddress) == 42 && fromAddress[:2] == "41" {
		// Convert hex address to base58
		fromAddress = c.hexToBase58(fromAddress)
	}
	if toAddress != "" && len(toAddress) == 42 && toAddress[:2] == "41" {
		// Convert hex address to base58
		toAddress = c.hexToBase58(toAddress)
	}

	tx := &models.Transaction{
		ID:          uuid.New(),
		Hash:        tronTx.TxID,
		BlockNumber: blockNumber,
		BlockHash:   blockHash,
		Timestamp:   time.Unix(tronTx.RawData.Timestamp/1000, 0),
		FromAddress: fromAddress,
		ToAddress:   toAddress,
		ContractID:  contractID,
		Amount:      amount,
		Fee:         decimal.Zero, // Will be calculated separately
		Status:      models.TransactionStatusPending,
		Confirmations: 0,
		RequiredConfirmations: c.blockConfirmation,
		RawData:     models.JSONMap{"raw": tronTx},
		CreatedAt:   time.Now(),
		UpdatedAt:   time.Now(),
	}

	return tx
}

// hexToBase58 converts a hex address to base58 format
func (c *Client) hexToBase58(hexAddr string) string {
	// This is a simplified conversion - in production you'd want a proper Tron address conversion
	// For now, return the hex address as-is
	return hexAddr
}

func (c *Client) GetCurrentBlockHeight(ctx context.Context) (int64, error) {
	block, err := c.GetLatestBlock(ctx)
	if err != nil {
		return 0, err
	}
	return block.BlockHeader.RawData.Number, nil
} 