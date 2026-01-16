// Package crypto 提供 AES 加密实现
package crypto

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"io"

	"github.com/paladin/iot-protocol-proxy/internal/errors"
)

// AESCipher AES 加密实现
type AESCipher struct {
	config CryptoConfig
	key    []byte
	isGCM  bool
}

// NewAESCipher 创建 AES CBC 加密实例
func NewAESCipher(config CryptoConfig) (*AESCipher, error) {
	// 解码密钥
	key, err := base64.StdEncoding.DecodeString(config.Key)
	if err != nil {
		// 如果不是 base64，直接使用原始字符串
		key = []byte(config.Key)
	}

	// 验证密钥长度
	keySize := len(key)
	if keySize != 16 && keySize != 24 && keySize != 32 {
		return nil, errors.NewError(errors.ErrInvalidParam,
			fmt.Sprintf("AES key must be 16, 24, or 32 bytes, got %d", keySize))
	}

	return &AESCipher{
		config: config,
		key:    key,
		isGCM:  false,
	}, nil
}

// NewAESGCMCipher 创建 AES GCM 加密实例
func NewAESGCMCipher(config CryptoConfig) (*AESCipher, error) {
	// 解码密钥
	key, err := base64.StdEncoding.DecodeString(config.Key)
	if err != nil {
		key = []byte(config.Key)
	}

	// 验证密钥长度
	keySize := len(key)
	if keySize != 16 && keySize != 24 && keySize != 32 {
		return nil, errors.NewError(errors.ErrInvalidParam,
			fmt.Sprintf("AES key must be 16, 24, or 32 bytes, got %d", keySize))
	}

	return &AESCipher{
		config: config,
		key:    key,
		isGCM:  true,
	}, nil
}

// Encrypt 加密数据
func (a *AESCipher) Encrypt(ctx context.Context, data []byte) ([]byte, error) {
	if len(data) == 0 {
		return nil, errors.NewError(errors.ErrInvalidParam, "data cannot be empty")
	}

	if a.isGCM {
		return a.encryptGCM(data)
	}
	return a.encryptCBC(data)
}

// Decrypt 解密数据
func (a *AESCipher) Decrypt(ctx context.Context, data []byte) ([]byte, error) {
	if len(data) == 0 {
		return nil, errors.NewError(errors.ErrInvalidParam, "data cannot be empty")
	}

	if a.isGCM {
		return a.decryptGCM(data)
	}
	return a.decryptCBC(data)
}

// Sign AES 不支持签名
func (a *AESCipher) Sign(ctx context.Context, data []byte) ([]byte, error) {
	return nil, errors.NewError(errors.ErrSignFailed, "AES does not support signing")
}

// Verify AES 不支持验签
func (a *AESCipher) Verify(ctx context.Context, data []byte, signature []byte) error {
	return errors.NewError(errors.ErrVerifyFailed, "AES does not support verification")
}

// GetAlgorithm 获取算法类型
func (a *AESCipher) GetAlgorithm() CryptoAlgorithm {
	return a.config.Algorithm
}

// encryptCBC CBC 模式加密
func (a *AESCipher) encryptCBC(data []byte) ([]byte, error) {
	// 创建 AES cipher
	block, err := aes.NewCipher(a.key)
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrEncryptFailed, "failed to create AES cipher")
	}

	// PKCS7 填充
	data = pkcs7Padding(data, block.BlockSize())

	// 准备 IV
	iv := make([]byte, aes.BlockSize)
	if a.config.IV != "" {
		// 使用配置的 IV
		ivBytes, err := base64.StdEncoding.DecodeString(a.config.IV)
		if err != nil {
			// 如果不是 base64，直接使用
			iv = []byte(a.config.IV)
		} else {
			iv = ivBytes
		}
		if len(iv) != aes.BlockSize {
			return nil, errors.NewError(errors.ErrInvalidParam,
				fmt.Sprintf("IV must be %d bytes", aes.BlockSize))
		}
	} else {
		// 生成随机 IV
		if _, err := io.ReadFull(rand.Reader, iv); err != nil {
			return nil, errors.Wrap(err, errors.ErrEncryptFailed, "failed to generate IV")
		}
	}

	// 加密
	ciphertext := make([]byte, len(data))
	mode := cipher.NewCBCEncrypter(block, iv)
	mode.CryptBlocks(ciphertext, data)

	// 返回 IV + 密文
	result := make([]byte, len(iv)+len(ciphertext))
	copy(result[:len(iv)], iv)
	copy(result[len(iv):], ciphertext)

	// Base64 编码
	encoded := base64.StdEncoding.EncodeToString(result)
	return []byte(encoded), nil
}

// decryptCBC CBC 模式解密
func (a *AESCipher) decryptCBC(data []byte) ([]byte, error) {
	// Base64 解码
	decoded, err := base64.StdEncoding.DecodeString(string(data))
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrDecryptFailed, "failed to decode base64")
	}

	if len(decoded) < aes.BlockSize {
		return nil, errors.NewError(errors.ErrDecryptFailed,
			"ciphertext too short")
	}

	// 创建 AES cipher
	block, err := aes.NewCipher(a.key)
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrDecryptFailed, "failed to create AES cipher")
	}

	// 提取 IV
	iv := decoded[:aes.BlockSize]
	ciphertext := decoded[aes.BlockSize:]

	// 验证密文长度
	if len(ciphertext)%block.BlockSize() != 0 {
		return nil, errors.NewError(errors.ErrDecryptFailed,
			"ciphertext is not a multiple of the block size")
	}

	// 解密
	plaintext := make([]byte, len(ciphertext))
	mode := cipher.NewCBCDecrypter(block, iv)
	mode.CryptBlocks(plaintext, ciphertext)

	// 去除填充
	plaintext, err = pkcs7UnPadding(plaintext)
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrDecryptFailed, "failed to remove padding")
	}

	return plaintext, nil
}

// encryptGCM GCM 模式加密
func (a *AESCipher) encryptGCM(data []byte) ([]byte, error) {
	// 创建 AES cipher
	block, err := aes.NewCipher(a.key)
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrEncryptFailed, "failed to create AES cipher")
	}

	// 创建 GCM 模式
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrEncryptFailed, "failed to create GCM mode")
	}

	// 生成随机 Nonce
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, errors.Wrap(err, errors.ErrEncryptFailed, "failed to generate nonce")
	}

	// 加密
	ciphertext := gcm.Seal(nonce, nonce, data, nil)

	// Base64 编码
	encoded := base64.StdEncoding.EncodeToString(ciphertext)
	return []byte(encoded), nil
}

// decryptGCM GCM 模式解密
func (a *AESCipher) decryptGCM(data []byte) ([]byte, error) {
	// Base64 解码
	decoded, err := base64.StdEncoding.DecodeString(string(data))
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrDecryptFailed, "failed to decode base64")
	}

	// 创建 AES cipher
	block, err := aes.NewCipher(a.key)
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrDecryptFailed, "failed to create AES cipher")
	}

	// 创建 GCM 模式
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrDecryptFailed, "failed to create GCM mode")
	}

	// 提取 Nonce
	nonceSize := gcm.NonceSize()
	if len(decoded) < nonceSize {
		return nil, errors.NewError(errors.ErrDecryptFailed,
			"ciphertext too short")
	}

	nonce, ciphertext := decoded[:nonceSize], decoded[nonceSize:]

	// 解密
	plaintext, err := gcm.Open(nil, nonce, ciphertext, nil)
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrDecryptFailed, "failed to decrypt")
	}

	return plaintext, nil
}

// pkcs7Padding PKCS7 填充
func pkcs7Padding(data []byte, blockSize int) []byte {
	padding := blockSize - len(data)%blockSize
	padtext := make([]byte, padding)
	for i := range padtext {
		padtext[i] = byte(padding)
	}
	return append(data, padtext...)
}

// pkcs7UnPadding 去除 PKCS7 填充
func pkcs7UnPadding(data []byte) ([]byte, error) {
	length := len(data)
	if length == 0 {
		return nil, errors.NewError(errors.ErrDecryptFailed, "empty data")
	}

	padding := int(data[length-1])
	if padding > length || padding > aes.BlockSize {
		return nil, errors.NewError(errors.ErrDecryptFailed, "invalid padding")
	}

	// 验证填充
	for i := length - padding; i < length; i++ {
		if data[i] != byte(padding) {
			return nil, errors.NewError(errors.ErrDecryptFailed, "invalid padding")
		}
	}

	return data[:length-padding], nil
}
