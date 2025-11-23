.PHONY: build test clean run docker-build docker-run help

# Application name
APP_NAME = tron-monitor

# Build flags
LDFLAGS = -w -s

# Default target
all: build

# Build the application
build:
	@echo "Building $(APP_NAME)..."
	go build -ldflags="$(LDFLAGS)" -o $(APP_NAME) .

# Run tests
test:
	@echo "Running tests..."
	go test -v ./...

# Run tests with coverage
test-coverage:
	@echo "Running tests with coverage..."
	go test -v -coverprofile=coverage.out ./...
	go tool cover -html=coverage.out -o coverage.html
	@echo "Coverage report generated: coverage.html"

# Clean build artifacts
clean:
	@echo "Cleaning build artifacts..."
	rm -f $(APP_NAME)
	rm -f coverage.out coverage.html

# Run the application
run: build
	@echo "Running $(APP_NAME)..."
	./$(APP_NAME)

# Run with hot reload (requires air)
dev:
	@echo "Running in development mode..."
	@if command -v air > /dev/null; then \
		air; \
	else \
		echo "Air not found. Install with: go install github.com/cosmtrek/air@latest"; \
		go run main.go; \
	fi

# Install air for hot reload
install-air:
	@echo "Installing air for hot reload..."
	go install github.com/cosmtrek/air@latest

# Build Docker image
docker-build:
	@echo "Building Docker image..."
	docker build -t $(APP_NAME) .

# Run with Docker Compose
docker-run:
	@echo "Starting services with Docker Compose..."
	docker-compose up -d

# Stop Docker Compose services
docker-stop:
	@echo "Stopping Docker Compose services..."
	docker-compose down

# View logs
docker-logs:
	docker-compose logs -f

# Database migrations
migrate-up:
	@echo "Running database migrations..."
	docker-compose run --rm migrate

# Format code
fmt:
	@echo "Formatting code..."
	go fmt ./...

# Lint code
lint:
	@echo "Linting code..."
	@if command -v golangci-lint > /dev/null; then \
		golangci-lint run; \
	else \
		echo "golangci-lint not found. Install with: go install github.com/golangci/golangci-lint/cmd/golangci-lint@latest"; \
	fi

# Install linting tools
install-tools:
	@echo "Installing development tools..."
	go install github.com/golangci/golangci-lint/cmd/golangci-lint@latest
	go install github.com/cosmtrek/air@latest

# Generate mocks (if using mockery)
mocks:
	@echo "Generating mocks..."
	@if command -v mockery > /dev/null; then \
		mockery --all; \
	else \
		echo "mockery not found. Install with: go install github.com/vektra/mockery/v2@latest"; \
	fi

# Check dependencies
deps:
	@echo "Checking dependencies..."
	go mod tidy
	go mod verify

# Security audit
audit:
	@echo "Running security audit..."
	go list -json -deps ./... | nancy sleuth

# Build for different platforms
build-linux:
	@echo "Building for Linux..."
	GOOS=linux GOARCH=amd64 go build -ldflags="$(LDFLAGS)" -o $(APP_NAME)-linux .

build-darwin:
	@echo "Building for macOS..."
	GOOS=darwin GOARCH=amd64 go build -ldflags="$(LDFLAGS)" -o $(APP_NAME)-darwin .

build-windows:
	@echo "Building for Windows..."
	GOOS=windows GOARCH=amd64 go build -ldflags="$(LDFLAGS)" -o $(APP_NAME)-windows.exe .

# Build all platforms
build-all: build-linux build-darwin build-windows

# Show help
help:
	@echo "Available targets:"
	@echo "  build        - Build the application"
	@echo "  test         - Run tests"
	@echo "  test-coverage- Run tests with coverage report"
	@echo "  clean        - Clean build artifacts"
	@echo "  run          - Build and run the application"
	@echo "  dev          - Run with hot reload (requires air)"
	@echo "  install-air  - Install air for hot reload"
	@echo "  docker-build - Build Docker image"
	@echo "  docker-run   - Start services with Docker Compose"
	@echo "  docker-stop  - Stop Docker Compose services"
	@echo "  docker-logs  - View Docker logs"
	@echo "  migrate-up   - Run database migrations"
	@echo "  fmt          - Format code"
	@echo "  lint         - Lint code"
	@echo "  install-tools- Install development tools"
	@echo "  mocks        - Generate mocks"
	@echo "  deps         - Check dependencies"
	@echo "  audit        - Security audit"
	@echo "  build-linux  - Build for Linux"
	@echo "  build-darwin - Build for macOS"
	@echo "  build-windows- Build for Windows"
	@echo "  build-all    - Build for all platforms"
	@echo "  help         - Show this help" 