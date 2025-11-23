package wallet

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/gfs980/app/models"

	"github.com/btcsuite/btcd/btcec"
	"github.com/btcsuite/btcd/btcec/v2/secp256k1"
	"github.com/btcsuite/btcutil/base58"
	"github.com/google/uuid"
	"github.com/sirupsen/logrus"
)

type Manager struct {
	logger *logrus.Logger
}

func NewManager(logger *logrus.Logger) *Manager {
	return &Manager{
		logger: logger,
	}
}

// GenerateWallet creates a new Tron wallet with private and public keys
func (m *Manager) GenerateWallet() (*models.Wallet, error) {
	// Generate private key
	privateKey, err := ecdsa.GenerateKey(secp256k1.S256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("failed to generate private key: %w", err)
	}

	// Get public key
	publicKey := privateKey.PublicKey

	// Convert to Tron address format
	address, err := m.publicKeyToAddress(&publicKey)
	if err != nil {
		return nil, fmt.Errorf("failed to convert public key to address: %w", err)
	}

	// Convert private key to hex string
	privateKeyBytes := privateKey.D.Bytes()
	privateKeyHex := hex.EncodeToString(privateKeyBytes)

	// Convert public key to hex string
	publicKeyBytes := append(publicKey.X.Bytes(), publicKey.Y.Bytes()...)
	publicKeyHex := hex.EncodeToString(publicKeyBytes)

	wallet := &models.Wallet{
		ID:         uuid.New(),
		Address:    address,
		PublicKey:  publicKeyHex,
		PrivateKey: &privateKeyHex,
		WalletType: models.WalletTypeOwned,
		CreatedAt:  time.Now(),
		UpdatedAt:  time.Now(),
	}

	m.logger.Infof("Generated new wallet: %s", address)
	return wallet, nil
}

// CreateMonitoredWallet creates a wallet entry for monitoring (without private key)
func (m *Manager) CreateMonitoredWallet(address string) (*models.Wallet, error) {
	// Validate Tron address format
	if !m.IsValidAddress(address) {
		return nil, fmt.Errorf("invalid Tron address format: %s", address)
	}

	wallet := &models.Wallet{
		ID:         uuid.New(),
		Address:    address,
		PublicKey:  "", // Empty for monitored wallets
		PrivateKey: nil,
		WalletType: models.WalletTypeMonitored,
		CreatedAt:  time.Now(),
		UpdatedAt:  time.Now(),
	}

	m.logger.Infof("Created monitored wallet: %s", address)
	return wallet, nil
}

// publicKeyToAddress converts a public key to Tron address format
func (m *Manager) publicKeyToAddress(publicKey *ecdsa.PublicKey) (string, error) {
	// Convert public key to bytes
	publicKeyBytes := append(publicKey.X.Bytes(), publicKey.Y.Bytes()...)

	// Add prefix for Tron address (0x41)
	addressBytes := append([]byte{0x41}, publicKeyBytes...)

	// Double SHA256 hash
	hash1 := sha256.Sum256(addressBytes)
	hash2 := sha256.Sum256(hash1[:])

	// Take first 4 bytes as checksum
	checksum := hash2[:4]

	// Combine address bytes with checksum
	finalBytes := append(addressBytes, checksum...)

	// Encode to Base58
	address := base58.Encode(finalBytes)

	return address, nil
}

// IsValidAddress validates if a string is a valid Tron address
func (m *Manager) IsValidAddress(address string) bool {
	if len(address) != 34 {
		return false
	}

	// Decode Base58
	decoded := base58.Decode(address)
	if len(decoded) != 25 {
		return false
	}

	// Check prefix (should be 0x41)
	if decoded[0] != 0x41 {
		return false
	}

	// Verify checksum
	addressBytes := decoded[:21]
	expectedChecksum := decoded[21:]

	hash1 := sha256.Sum256(addressBytes)
	hash2 := sha256.Sum256(hash1[:])
	actualChecksum := hash2[:4]

	return bytes.Equal(expectedChecksum, actualChecksum)
}

// SignTransaction signs a transaction with the private key
func (m *Manager) SignTransaction(privateKeyHex string, transactionData []byte) ([]byte, error) {
	// Decode private key
	privateKeyBytes, err := hex.DecodeString(privateKeyHex)
	if err != nil {
		return nil, fmt.Errorf("failed to decode private key: %w", err)
	}

	// Create private key
	privateKey, _ := btcec.PrivKeyFromBytes(privateKeyBytes)

	// Sign the transaction data
	signature, err := privateKey.Sign(transactionData)
	if err != nil {
		return nil, fmt.Errorf("failed to sign transaction: %w", err)
	}

	return signature.Serialize(), nil
}

// GetWalletBalance retrieves the balance for a wallet (placeholder for future implementation)
func (m *Manager) GetWalletBalance(address string) (map[string]interface{}, error) {
	// This would typically call the Tron API to get balances
	// For now, return a placeholder
	return map[string]interface{}{
		"trx": 0,
		"usdt": 0,
	}, nil
}

// ValidateTransaction validates if a transaction involves our monitored wallets
func (m *Manager) ValidateTransaction(tx *models.Transaction, monitoredAddresses []string) bool {
	// Check if from_address is in our monitored addresses
	for _, addr := range monitoredAddresses {
		if tx.FromAddress == addr {
			return true
		}
	}

	// Check if to_address is in our monitored addresses
	for _, addr := range monitoredAddresses {
		if tx.ToAddress == addr {
			return true
		}
	}

	return false
}

// GetMonitoredAddresses extracts addresses from wallet list
func (m *Manager) GetMonitoredAddresses(wallets []*models.Wallet) []string {
	addresses := make([]string, 0, len(wallets))
	for _, wallet := range wallets {
		addresses = append(addresses, wallet.Address)
	}
	return addresses
} 