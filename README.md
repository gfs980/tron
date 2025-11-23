# Tron Blockchain Monitor

A high-performance Go application for monitoring Tron blockchain transactions and blocks. This application tracks transactions for specific wallet addresses, manages block confirmations, and provides real-time notifications via Kafka.

## Features

- **Real-time Transaction Monitoring**: Monitor transactions for owned and monitored wallets
- **Block Confirmation System**: Wait for 10 block confirmations before marking transactions as confirmed
- **Rollback Support**: Handle blockchain reorganizations and rollback invalid blocks
- **Kafka Integration**: Send transaction and block events to Kafka topics
- **Wallet Management**: Generate new wallets or monitor existing addresses
- **High Performance**: Concurrent processing with worker pools and buffered channels
- **Health Monitoring**: Built-in health checks and metrics endpoints
- **Docker Support**: Complete containerized deployment with PostgreSQL and Kafka

## Architecture

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Tron Node     │    │   Tron Monitor  │    │   PostgreSQL    │
│   (WebSocket)   │───▶│   Application   │───▶│   Database      │
└─────────────────┘    └─────────────────┘    └─────────────────┘
                              │
                              ▼
                       ┌─────────────────┐
                       │     Kafka       │
                       │   (Messages)    │
                       └─────────────────┘
```

## Quick Start

### Prerequisites

- Docker and Docker Compose
- Go 1.21+ (for local development)
- Access to a Tron node (API and WebSocket endpoints)

### Using Docker Compose

1. **Clone the repository**

   ```bash
   git clone <repository-url>
   cd tron-monitor
   ```

2. **Configure your Tron node endpoints**
   Edit `config/config.yaml`:

   ```yaml
   tron:
     api_endpoint: 'http://your-tron-node:8090'
     websocket_url: 'ws://your-tron-node:8091'
   ```

3. **Start the application**

   ```bash
   docker-compose up -d
   ```

4. **Check the status**

   ```bash
   # Health check
   curl http://localhost:8080/health

   # Metrics
   curl http://localhost:8080/metrics
   ```

### Local Development

1. **Install dependencies**

   ```bash
   go mod download
   ```

2. **Set up PostgreSQL**

   ```bash
   # Using Docker
   docker run -d --name postgres \
     -e POSTGRES_DB=tron_monitor \
     -e POSTGRES_USER=tron_monitor \
     -e POSTGRES_PASSWORD=password \
     -p 5432:5432 \
     postgres:15-alpine
   ```

3. **Set up Kafka**

   ```bash
   # Using Docker Compose (Kafka only)
   docker-compose up -d zookeeper kafka
   ```

4. **Run the application**
   ```bash
   go run main.go
   ```

## Configuration

### Environment Variables

- `CONFIG_PATH`: Path to configuration file (default: `config/config.yaml`)
- `LOG_LEVEL`: Logging level (default: `info`)

### Configuration File

```yaml
database:
  host: 'localhost'
  port: 5432
  user: 'tron_monitor'
  password: 'password'
  dbname: 'tron_monitor'
  sslmode: 'disable'

tron:
  api_endpoint: 'http://localhost:8090'
  websocket_url: 'ws://localhost:8091'
  block_confirmation: 10
  sync_interval: '5s'
  max_retries: 3
  retry_delay: '1s'

kafka:
  brokers:
    - 'localhost:9092'
  topic_transactions: 'tron-transactions'
  topic_blocks: 'tron-blocks'
  group_id: 'tron-monitor-group'
  max_message_bytes: 1048576
  batch_timeout: '100ms'
  batch_size: 100

app:
  log_level: 'info'
  worker_pool_size: 10
  queue_buffer_size: 1000
  health_check_port: 8080
  graceful_shutdown: '30s'
```

## API Endpoints

### Health Check

```
GET /health
```

Returns application health status and sync information.

### Metrics

```
GET /metrics
```

Returns Prometheus-style metrics for monitoring.

## Database Schema

### Tables

- **wallets**: Store wallet information (owned and monitored)
- **transactions**: Store blockchain transactions
- **blocks**: Store blockchain blocks
- **contracts**: Store smart contract information

### Key Features

- **Transaction Status**: `pending` → `confirmed` → `rolled_back`
- **Block Confirmation**: 10 blocks required for confirmation
- **Rollback Support**: Automatic rollback of invalid blocks
- **Indexing**: Optimized indexes for high-performance queries

## Kafka Topics

### Transaction Events

- **Topic**: `tron-transactions`
- **Message Format**:
  ```json
  {
    "type": "transaction",
    "timestamp": "2024-01-01T00:00:00Z",
    "data": {
      "transaction_id": "uuid",
      "hash": "tx_hash",
      "status": "pending|confirmed",
      "block_number": 12345,
      "from_address": "TR...",
      "to_address": "TR...",
      "contract_id": "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t",
      "amount": "1000000",
      "confirmations": 5
    }
  }
  ```

### Block Events

- **Topic**: `tron-blocks`
- **Message Format**:
  ```json
  {
    "type": "block",
    "timestamp": "2024-01-01T00:00:00Z",
    "data": {
      "block_id": "uuid",
      "number": 12345,
      "hash": "block_hash",
      "status": "pending|confirmed",
      "confirmations": 10
    }
  }
  ```

## Wallet Management

### Adding Monitored Wallets

```go
// Add a wallet to monitor (without private key)
err := monitor.AddMonitoredWallet(ctx, "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t")
```

### Generating New Wallets

```go
// Generate a new wallet with private key
wallet, err := monitor.GenerateWallet(ctx)
if err != nil {
    log.Fatal(err)
}
fmt.Printf("Generated wallet: %s\n", wallet.Address)
```

## Performance Considerations

### Concurrency

- **Worker Pools**: Configurable worker pools for block and transaction processing
- **Buffered Channels**: Prevent blocking with configurable buffer sizes
- **Semaphore Control**: Limit concurrent operations

### Database Optimization

- **Connection Pooling**: Optimized PostgreSQL connection settings
- **Indexes**: Comprehensive indexing for fast queries
- **Batch Operations**: Efficient batch processing for Kafka messages

### Monitoring

- **Health Checks**: Built-in health monitoring
- **Metrics**: Prometheus-compatible metrics
- **Logging**: Structured JSON logging

## Troubleshooting

### Common Issues

1. **WebSocket Connection Failed**

   - Verify Tron node WebSocket endpoint
   - Check network connectivity
   - Ensure node is running and accessible

2. **Database Connection Issues**

   - Verify PostgreSQL is running
   - Check connection credentials
   - Ensure database exists

3. **Kafka Connection Issues**
   - Verify Kafka brokers are accessible
   - Check topic permissions
   - Ensure Zookeeper is running

### Logs

Application logs are in JSON format:

```json
{
  "level": "info",
  "msg": "Processed transaction abc123: TR... -> TR..., Amount: 1000000 USDT",
  "time": "2024-01-01T00:00:00Z"
}
```

### Metrics

Monitor application performance:

```bash
# Get current metrics
curl http://localhost:8080/metrics

# Example output
tron_last_block_number 12345
tron_pending_transactions 5
tron_pending_blocks 2
tron_sync_timestamp 1704067200
```

## Development

### Building

```bash
# Build binary
go build -o tron-monitor .

# Build Docker image
docker build -t tron-monitor .
```

### Testing

```bash
# Run tests
go test ./...

# Run with coverage
go test -cover ./...
```

### Database Migrations

```bash
# Run migrations
docker-compose run migrate

# Or manually
migrate -path database/migrations -database "postgres://tron_monitor:password@localhost:5432/tron_monitor?sslmode=disable" up
```

## License

This project is licensed under the MIT License - see the LICENSE file for details.

## Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests
5. Submit a pull request

## Support

For support and questions:

- Create an issue in the repository
- Check the documentation
- Review the configuration examples
