// Package crypto 提供加密解密和签名验签功能
package crypto

import (
	"context"
	"fmt"

	"github.com/paladin/iot-protocol-proxy/internal/errors"
)

// CryptoAlgorithm 加密算法类型
type CryptoAlgorithm string

const (
	// AES 算法
	AES128CBC CryptoAlgorithm = "AES_128_CBC"
	AES192CBC CryptoAlgorithm = "AES_192_CBC"
	AES256CBC CryptoAlgorithm = "AES_256_CBC"
	AES128GCM CryptoAlgorithm = "AES_128_GCM"
	AES192GCM CryptoAlgorithm = "AES_192_GCM"
	AES256GCM CryptoAlgorithm = "AES_256_GCM"

	// RSA 算法
	RSA1024 CryptoAlgorithm = "RSA_1024"
	RSA2048 CryptoAlgorithm = "RSA_2048"
	RSA3072 CryptoAlgorithm = "RSA_3072"
	RSA4096 CryptoAlgorithm = "RSA_4096"

	// 编码算法
	Base64 CryptoAlgorithm = "BASE64"
	Hex    CryptoAlgorithm = "HEX"
)

// EncryptMode 加密模式
type EncryptMode string

const (
	ModeECB EncryptMode = "ECB"
	ModeCBC EncryptMode = "CBC"
	ModeGCM EncryptMode = "GCM"
)

// Padding 填充模式
type Padding string

const (
	PaddingPKCS7     Padding = "PKCS7"
	PaddingPKCS5     Padding = "PKCS5"
	PaddingNoPadding Padding = "NoPadding"
)

// CryptoConfig 加密配置
type CryptoConfig struct {
	Algorithm  CryptoAlgorithm `json:"algorithm"`
	Key        string          `json:"key"`        // 密钥（AES用16/24/32字节，RSA用公钥/私钥）
	IV         string          `json:"iv"`         // 初始化向量（CBC模式需要）
	Mode       EncryptMode     `json:"mode"`       // 加密模式
	Padding    Padding         `json:"padding"`    // 填充模式
	PublicKey  string          `json:"publicKey"`  // RSA公钥
	PrivateKey string          `json:"privateKey"` // RSA私钥
}

// Engine 加密引擎接口
type Engine interface {
	// Encrypt 加密数据
	Encrypt(ctx context.Context, data []byte) ([]byte, error)

	// Decrypt 解密数据
	Decrypt(ctx context.Context, data []byte) ([]byte, error)

	// Sign 签名数据
	Sign(ctx context.Context, data []byte) ([]byte, error)

	// Verify 验证签名
	Verify(ctx context.Context, data []byte, signature []byte) error

	// GetAlgorithm 获取算法类型
	GetAlgorithm() CryptoAlgorithm
}

// Manager 加密管理器
type Manager struct {
	engines map[CryptoAlgorithm]Engine
}

// NewManager 创建加密管理器
func NewManager() *Manager {
	return &Manager{
		engines: make(map[CryptoAlgorithm]Engine),
	}
}

// Register 注册加密引擎
func (m *Manager) Register(algorithm CryptoAlgorithm, engine Engine) {
	m.engines[algorithm] = engine
}

// GetEngine 获取加密引擎
func (m *Manager) GetEngine(algorithm CryptoAlgorithm) (Engine, error) {
	engine, ok := m.engines[algorithm]
	if !ok {
		return nil, errors.NewError(errors.ErrEncryptFailed,
			fmt.Sprintf("unsupported algorithm: %s", algorithm))
	}
	return engine, nil
}

// CreateEngine 创建加密引擎
func CreateEngine(config CryptoConfig) (Engine, error) {
	switch config.Algorithm {
	case AES128CBC, AES192CBC, AES256CBC:
		return NewAESCipher(config)
	case AES128GCM, AES192GCM, AES256GCM:
		return NewAESGCMCipher(config)
	case RSA1024, RSA2048, RSA3072, RSA4096:
		return NewRSACipher(config)
	case Base64:
		return NewBase64Cipher()
	case Hex:
		return NewHexCipher()
	default:
		return nil, errors.NewError(errors.ErrEncryptFailed,
			fmt.Sprintf("unsupported algorithm: %s", config.Algorithm))
	}
}

// ValidateConfig 验证加密配置
func ValidateConfig(config CryptoConfig) error {
	switch config.Algorithm {
	case AES128CBC, AES192CBC, AES256CBC, AES128GCM, AES192GCM, AES256GCM:
		if config.Key == "" {
			return errors.NewError(errors.ErrInvalidParam, "AES key is required")
		}
		// 验证密钥长度
		keyLen := len(config.Key)
		switch config.Algorithm {
		case AES128CBC, AES128GCM:
			if keyLen != 16 {
				return errors.NewError(errors.ErrInvalidParam,
					fmt.Sprintf("AES-128 requires 16 bytes key, got %d", keyLen))
			}
		case AES192CBC, AES192GCM:
			if keyLen != 24 {
				return errors.NewError(errors.ErrInvalidParam,
					fmt.Sprintf("AES-192 requires 24 bytes key, got %d", keyLen))
			}
		case AES256CBC, AES256GCM:
			if keyLen != 32 {
				return errors.NewError(errors.ErrInvalidParam,
					fmt.Sprintf("AES-256 requires 32 bytes key, got %d", keyLen))
			}
		}

	case RSA1024, RSA2048, RSA3072, RSA4096:
		// RSA 至少需要公钥或私钥之一
		if config.PublicKey == "" && config.PrivateKey == "" {
			return errors.NewError(errors.ErrInvalidParam,
				"RSA requires at least public key or private key")
		}

	case Base64, Hex:
		// 编码算法不需要额外配置

	default:
		return errors.NewError(errors.ErrInvalidParam,
			fmt.Sprintf("unsupported algorithm: %s", config.Algorithm))
	}

	return nil
}
