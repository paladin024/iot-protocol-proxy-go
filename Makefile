# IoT Protocol Proxy Makefile

.PHONY: all build clean test run docker-build docker-run deps lint fmt vet help

# 变量定义
BINARY_NAME=iot-proxy
VERSION?=$(shell git describe --tags --always --dirty 2>/dev/null || echo "dev")
BUILD_TIME=$(shell date -u +"%Y-%m-%dT%H:%M:%SZ")
GIT_COMMIT=$(shell git rev-parse --short HEAD 2>/dev/null || echo "unknown")

# Go 相关变量
GOCMD=go
GOBUILD=$(GOCMD) build
GOTEST=$(GOCMD) test
GOGET=$(GOCMD) get
GOMOD=$(GOCMD) mod
GOFMT=gofmt
GOVET=go vet

# 构建目录
BUILD_DIR=build
CMD_DIR=cmd/iot-proxy

# 构建标志
LDFLAGS=-ldflags "-X main.version=$(VERSION) -X main.buildTime=$(BUILD_TIME) -X main.gitCommit=$(GIT_COMMIT)"

# 默认目标
all: deps fmt vet lint test build

# 下载依赖
deps:
	@echo "Downloading dependencies..."
	$(GOMOD) download
	$(GOMOD) tidy

# 格式化代码
fmt:
	@echo "Formatting code..."
	$(GOFMT) -s -w .

# 检查代码
vet:
	@echo "Vetting code..."
	$(GOVET) ./...

# 代码检查
lint:
	@echo "Linting code..."
	@if command -v golangci-lint >/dev/null 2>&1; then \
		golangci-lint run ./...; \
	else \
		echo "golangci-lint not installed. Run: go install github.com/golangci/golangci-lint/cmd/golangci-lint@latest"; \
	fi

# 运行测试
test:
	@echo "Running tests..."
	$(GOTEST) -v -race -coverprofile=coverage.out ./...
	$(GOTEST) -covermode=atomic ./...

# 运行测试并生成覆盖率报告
test-coverage: test
	@echo "Generating coverage report..."
	$(GOCMD) tool cover -html=coverage.out -o coverage.html
	@echo "Coverage report: coverage.html"

# 构建
build: deps fmt vet
	@echo "Building $(BINARY_NAME)..."
	@mkdir -p $(BUILD_DIR)
	$(GOBUILD) $(LDFLAGS) -o $(BUILD_DIR)/$(BINARY_NAME) $(CMD_DIR)
	@echo "Build complete: $(BUILD_DIR)/$(BINARY_NAME)"

# 构建所有平台
build-all: deps fmt vet
	@echo "Building for all platforms..."
	@mkdir -p $(BUILD_DIR)
	@echo "Building for Linux amd64..."
	GOOS=linux GOARCH=amd64 $(GOBUILD) $(LDFLAGS) -o $(BUILD_DIR)/$(BINARY_NAME)-linux-amd64 $(CMD_DIR)
	@echo "Building for Linux arm64..."
	GOOS=linux GOARCH=arm64 $(GOBUILD) $(LDFLAGS) -o $(BUILD_DIR)/$(BINARY_NAME)-linux-arm64 $(CMD_DIR)
	@echo "Building for Darwin amd64..."
	GOOS=darwin GOARCH=amd64 $(GOBUILD) $(LDFLAGS) -o $(BUILD_DIR)/$(BINARY_NAME)-darwin-amd64 $(CMD_DIR)
	@echo "Building for Darwin arm64..."
	GOOS=darwin GOARCH=arm64 $(GOBUILD) $(LDFLAGS) -o $(BUILD_DIR)/$(BINARY_NAME)-darwin-arm64 $(CMD_DIR)
	@echo "Building for Windows amd64..."
	GOOS=windows GOARCH=amd64 $(GOBUILD) $(LDFLAGS) -o $(BUILD_DIR)/$(BINARY_NAME)-windows-amd64.exe $(CMD_DIR)
	@echo "Build complete"

# 运行
run:
	@echo "Running $(BINARY_NAME)..."
	$(GOBUILD) $(LDFLAGS) -o $(BUILD_DIR)/$(BINARY_NAME) $(CMD_DIR)
	./$(BUILD_DIR)/$(BINARY_NAME) -config ./config/iot-proxy.yaml

# 开发模式运行（使用热重载）
run-dev:
	@echo "Running in development mode..."
	@if command -v air >/dev/null 2>&1; then \
		air; \
	else \
		echo "air not installed. Run: go install github.com/cosmtrek/air@latest"; \
		$(GOBUILD) $(LDFLAGS) -o $(BUILD_DIR)/$(BINARY_NAME) $(CMD_DIR) && \
		./$(BUILD_DIR)/$(BINARY_NAME) -config ./config/iot-proxy.yaml; \
	fi

# 清理
clean:
	@echo "Cleaning..."
	@rm -rf $(BUILD_DIR)
	@rm -f coverage.out coverage.html
	@echo "Clean complete"

# Docker 构建
docker-build:
	@echo "Building Docker image..."
	docker build -t iot-protocol-proxy:$(VERSION) .
	docker tag iot-protocol-proxy:$(VERSION) iot-protocol-proxy:latest
	@echo "Docker image built"

# Docker 运行
docker-run:
	@echo "Running Docker container..."
	docker run -d -p 8080:8080 -v $(PWD)/config:/app/config iot-protocol-proxy:latest

# Docker 停止
docker-stop:
	@echo "Stopping Docker container..."
	@docker ps -q --filter "ancestor=iot-protocol-proxy" | xargs -r docker stop

# 安装开发工具
install-tools:
	@echo "Installing development tools..."
	@go install github.com/cosmtrek/air@latest
	@go install github.com/golangci/golangci-lint/cmd/golangci-lint@latest
	@go install github.com/golangci/golangci-lint/cmd/golangci-lint@latest
	@echo "Development tools installed"

# 生成配置文件
gen-config:
	@echo "Generating configuration file..."
	@mkdir -p config
	@cp config/iot-proxy.yaml.example config/iot-proxy.yaml 2>/dev/null || echo "Config file already exists"

# 帮助
help:
	@echo "Available targets:"
	@echo "  all           - Run deps, fmt, vet, lint, test and build"
	@echo "  deps          - Download dependencies"
	@echo "  fmt           - Format code"
	@echo "  vet           - Vet code"
	@echo "  lint          - Lint code"
	@echo "  test          - Run tests"
	@echo "  test-coverage - Run tests with coverage"
	@echo "  build         - Build the binary"
	@echo "  build-all     - Build for all platforms"
	@echo "  run           - Build and run"
	@echo "  run-dev       - Run in development mode with hot reload"
	@echo "  clean         - Clean build artifacts"
	@echo "  docker-build  - Build Docker image"
	@echo "  docker-run    - Run Docker container"
	@echo "  docker-stop   - Stop Docker container"
	@echo "  install-tools - Install development tools"
	@echo "  gen-config    - Generate configuration file"
	@echo "  help          - Show this help message"
