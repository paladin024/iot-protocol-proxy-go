package config

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/paladin/iot-protocol-proxy/internal/errors"
	"gopkg.in/yaml.v3"
)

// Loader 配置加载器
type Loader struct {
	mu       sync.RWMutex
	config   *Config
	watchers []chan *Config
}

// NewLoader 创建配置加载器
func NewLoader() *Loader {
	return &Loader{
		config:   GetDefaultConfig(),
		watchers: make([]chan *Config, 0),
	}
}

// Load 加载配置文件
func (l *Loader) Load(path string) (*Config, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	// 检查文件是否存在
	if _, err := os.Stat(path); os.IsNotExist(err) {
		return nil, errors.Wrap(err, errors.ErrConfigLoad,
			fmt.Sprintf("config file not found: %s", path))
	}

	// 读取文件内容
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrConfigLoad,
			fmt.Sprintf("failed to read config file: %s", path))
	}

	// 解析 YAML
	return l.loadBytes(data)
}

// LoadFromReader 从 Reader 加载配置
func (l *Loader) LoadFromReader(reader io.Reader) (*Config, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrConfigLoad,
			"failed to read config from reader")
	}

	return l.loadBytes(data)
}

// loadBytes 从字节数组加载配置
func (l *Loader) loadBytes(data []byte) (*Config, error) {
	cfg := GetDefaultConfig()

	// 解析 YAML
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, errors.Wrap(err, errors.ErrConfigLoad,
			"failed to parse YAML config")
	}

	// 验证配置
	if err := l.Validate(cfg); err != nil {
		return nil, err
	}

	l.config = cfg
	return cfg, nil
}

// Validate 验证配置
func (l *Loader) Validate(cfg *Config) error {
	if cfg == nil {
		return errors.NewError(errors.ErrConfigValidate, "config is nil")
	}

	// 验证版本
	if cfg.Version == "" {
		return errors.NewErrorWithDetails(errors.ErrConfigValidate,
			"version is required", "Please specify config version")
	}

	// 验证服务器配置
	if cfg.Server.Port <= 0 || cfg.Server.Port > 65535 {
		return errors.NewErrorWithDetails(errors.ErrConfigValidate,
			"invalid server port", "Port must be between 1 and 65535")
	}

	// 验证数据源配置
	if err := cfg.ValidateSourceIDs(); err != nil {
		return errors.Wrap(err, errors.ErrConfigValidate,
			"source ID validation failed")
	}

	// 验证输出配置
	if err := cfg.ValidateSinkIDs(); err != nil {
		return errors.Wrap(err, errors.ErrConfigValidate,
			"sink ID validation failed")
	}

	// 验证路由配置
	if err := cfg.ValidateRoutes(); err != nil {
		return errors.Wrap(err, errors.ErrConfigValidate,
			"route validation failed")
	}

	return nil
}

// Watch 监听配置文件变化
func (l *Loader) Watch(path string, callback func(*Config, error)) error {
	absPath, err := filepath.Abs(path)
	if err != nil {
		return errors.Wrap(err, errors.ErrConfigLoad,
			"failed to get absolute path")
	}

	watcher := &configWatcher{
		loader:   l,
		path:     absPath,
		callback: callback,
		stopCh:   make(chan struct{}),
	}

	go watcher.watch()

	return nil
}

// configWatcher 配置文件监听器
type configWatcher struct {
	loader   *Loader
	path     string
	callback func(*Config, error)
	stopCh   chan struct{}
	once     sync.Once
}

// watch 监听配置文件变化
func (w *configWatcher) watch() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	var lastModTime time.Time

	for {
		select {
		case <-ticker.C:
			info, err := os.Stat(w.path)
			if err != nil {
				if w.callback != nil {
					w.callback(nil, err)
				}
				continue
			}

			if !info.ModTime().Equal(lastModTime) {
				lastModTime = info.ModTime()

				cfg, err := w.loader.Load(w.path)
				if w.callback != nil {
					w.callback(cfg, err)
				}
			}

		case <-w.stopCh:
			return
		}
	}
}

// Stop 停止监听
func (w *configWatcher) Stop() {
	w.once.Do(func() {
		close(w.stopCh)
	})
}

// GetConfig 获取当前配置
func (l *Loader) GetConfig() *Config {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.config
}

// Reload 重新加载配置
func (l *Loader) Reload(path string) error {
	cfg, err := l.Load(path)
	if err != nil {
		return err
	}

	l.mu.Lock()
	l.config = cfg
	l.mu.Unlock()

	// 通知所有监听器
	for _, watcher := range l.watchers {
		select {
		case watcher <- cfg:
		default:
			// 通道满了，跳过
		}
	}

	return nil
}

// Subscribe 订阅配置变化
func (l *Loader) Subscribe() <-chan *Config {
	ch := make(chan *Config, 1)
	l.mu.Lock()
	l.watchers = append(l.watchers, ch)
	l.mu.Unlock()
	return ch
}

// Unsubscribe 取消订阅
func (l *Loader) Unsubscribe(ch <-chan *Config) {
	l.mu.Lock()
	defer l.mu.Unlock()

	for i, watcher := range l.watchers {
		// 通过比较通道地址来匹配（因为方向不同无法直接比较）
		// 只能通过检查是否已关闭或其他方式来判断
		select {
		case <-watcher:
			// 通道已关闭或无数据，跳过
		default:
			// 通道仍然活跃，但无法直接比较
			// 这里简化处理：使用索引逻辑
			if i < len(l.watchers) && cap(l.watchers[i]) == cap(ch) {
				l.watchers = append(l.watchers[:i], l.watchers[i+1:]...)
				close(watcher)
				break
			}
		}
	}
}

// LoadConfigFile 加载配置文件的便捷函数
func LoadConfigFile(path string) (*Config, error) {
	loader := NewLoader()
	return loader.Load(path)
}

// MustLoadConfigFile 加载配置文件，失败则panic
func MustLoadConfigFile(path string) *Config {
	cfg, err := LoadConfigFile(path)
	if err != nil {
		panic(fmt.Sprintf("failed to load config: %v", err))
	}
	return cfg
}
