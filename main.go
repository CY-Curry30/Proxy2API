package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"strconv"

	"Proxy2API/internal/app"
	"Proxy2API/internal/config"
	"Proxy2API/internal/monitor"

	"gopkg.in/natefinch/lumberjack.v2"
)

func main() {
	var configPath string
	var port int
	flag.StringVar(&configPath, "config", "config.yaml", "legacy config/workspace path; initializes an empty workspace when no config exists")
	flag.IntVar(&port, "port", 9091, "management panel port (1-65535); overrides the configured port")
	flag.Parse()
	if port < 1 || port > 65535 {
		log.Fatalf("管理面板端口无效: %d（有效范围：1-65535）", port)
	}

	explicitConfig := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "config" {
			explicitConfig = true
		}
	})
	if !explicitConfig {
		var err error
		configPath, err = defaultConfigPath()
		if err != nil {
			log.Fatalf("定位工作区失败: %v", err)
		}
	}

	workspace, err := config.LoadWorkspace(configPath, nil)
	if err != nil {
		log.Fatalf("加载项目工作区失败: %v", err)
	}
	host, _, err := net.SplitHostPort(workspace.Management.Listen)
	if err != nil {
		log.Fatalf("管理面板监听地址无效 %q: %v", workspace.Management.Listen, err)
	}
	workspace.Management.Listen = net.JoinHostPort(host, strconv.Itoa(port))

	// Setup logging based on config
	setupLogging(workspace.Log)
	log.Printf("工作区目录: %s", workspace.RootDir())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := app.RunWorkspace(ctx, workspace); err != nil {
		fmt.Fprintf(os.Stderr, "代理池异常退出: %v\n", err)
		os.Exit(1)
	}
}

// Keep existing working-directory deployments compatible. A standalone binary
// launched from an unrelated directory stores its new workspace beside itself.
func defaultConfigPath() (string, error) {
	for _, name := range []string{config.WorkspaceFileName, "config.yaml", config.SharedConfigFileName} {
		if _, err := os.Stat(name); !os.IsNotExist(err) {
			return "config.yaml", nil
		}
	}
	executable, err := os.Executable()
	if err != nil {
		return "", err
	}
	return filepath.Join(filepath.Dir(executable), "config.yaml"), nil
}

func setupLogging(logCfg config.LogConfig) {
	log.SetFlags(log.Ldate | log.Ltime | log.Lshortfile)

	// Always include the in-memory ring buffer for dashboard console
	writers := []io.Writer{os.Stdout, monitor.LogWriter()}

	if logCfg.Output == "file" {
		// Ensure log directory exists
		logDir := filepath.Dir(logCfg.File)
		if err := os.MkdirAll(logDir, 0o755); err != nil {
			log.Printf("\u26a0\ufe0f 创建日志目录 %s 失败: %v，将改用标准输出", logDir, err)
		} else {
			lj := &lumberjack.Logger{
				Filename:   logCfg.File,
				MaxSize:    logCfg.MaxSize, // MB
				MaxBackups: logCfg.MaxBackups,
				MaxAge:     logCfg.MaxAge, // days
				Compress:   logCfg.Compress,
			}
			writers = append(writers, lj)
			log.Printf("\u2705 已启用日志轮转: 文件=%s，最大大小=%dMB，备份数=%d，保留天数=%d",
				logCfg.File, logCfg.MaxSize, logCfg.MaxBackups, logCfg.MaxAge)
		}
	}

	log.SetOutput(io.MultiWriter(writers...))
}
