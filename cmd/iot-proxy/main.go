package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/paladin/iot-protocol-proxy/internal/app"
	"github.com/paladin/iot-protocol-proxy/internal/logger"
	"go.uber.org/zap"
)

var (
	version   = "1.0.0"
	buildTime = "unknown"
	gitCommit = "unknown"
)

func main() {
	// 命令行参数
	configPath := flag.String("config", "./config/iot-proxy.yaml", "Path to configuration file")
	showVersion := flag.Bool("version", false, "Show version information")
	flag.Parse()

	// 显示版本信息
	if *showVersion {
		fmt.Printf("IoT Protocol Proxy\n")
		fmt.Printf("Version: %s\n", version)
		fmt.Printf("Build Time: %s\n", buildTime)
		fmt.Printf("Git Commit: %s\n", gitCommit)
		os.Exit(0)
	}

	// 创建应用
	application, err := app.NewApp(&app.Config{
		ConfigPath: *configPath,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to create application: %v\n", err)
		os.Exit(1)
	}

	// 运行应用
	if err := application.Run(); err != nil {
		logger.Error("Application error", zap.Error(err))
		os.Exit(1)
	}
}
