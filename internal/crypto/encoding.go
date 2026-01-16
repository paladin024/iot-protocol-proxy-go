// Package crypto 提供 Base64 和 Hex 编码实现
package crypto

import (
	"context"
	"encoding/base64"
	"encoding/hex"

	"github.com/paladin/iot-protocol-proxy/internal/errors"
)

// Base64Cipher Base64 编码实现
type Base64Cipher struct{}

// NewBase64Cipher 创建 Base64 编码实例
func NewBase64Cipher() (*Base64Cipher, error) {
	return &Base64Cipher{}, nil
}

// Encrypt 编码（实际上是 Base64 编码）
func (b *Base64Cipher) Encrypt(ctx context.Context, data []byte) ([]byte, error) {
	if len(data) == 0 {
		return nil, errors.NewError(errors.ErrInvalidParam, "data cannot be empty")
	}

	encoded := base64.StdEncoding.EncodeToString(data)
	return []byte(encoded), nil
}

// Decrypt 解码（实际上是 Base64 解码）
func (b *Base64Cipher) Decrypt(ctx context.Context, data []byte) ([]byte, error) {
	if len(data) == 0 {
		return nil, errors.NewError(errors.ErrInvalidParam, "data cannot be empty")
	}

	decoded, err := base64.StdEncoding.DecodeString(string(data))
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrDecryptFailed, "failed to decode base64")
	}

	return decoded, nil
}

// Sign Base64 不支持签名
func (b *Base64Cipher) Sign(ctx context.Context, data []byte) ([]byte, error) {
	return nil, errors.NewError(errors.ErrSignFailed, "Base64 does not support signing")
}

// Verify Base64 不支持验签
func (b *Base64Cipher) Verify(ctx context.Context, data []byte, signature []byte) error {
	return errors.NewError(errors.ErrVerifyFailed, "Base64 does not support verification")
}

// GetAlgorithm 获取算法类型
func (b *Base64Cipher) GetAlgorithm() CryptoAlgorithm {
	return Base64
}

// HexCipher Hex 编码实现
type HexCipher struct{}

// NewHexCipher 创建 Hex 编码实例
func NewHexCipher() (*HexCipher, error) {
	return &HexCipher{}, nil
}

// Encrypt 编码（实际上是 Hex 编码）
func (h *HexCipher) Encrypt(ctx context.Context, data []byte) ([]byte, error) {
	if len(data) == 0 {
		return nil, errors.NewError(errors.ErrInvalidParam, "data cannot be empty")
	}

	encoded := hex.EncodeToString(data)
	return []byte(encoded), nil
}

// Decrypt 解码（实际上是 Hex 解码）
func (h *HexCipher) Decrypt(ctx context.Context, data []byte) ([]byte, error) {
	if len(data) == 0 {
		return nil, errors.NewError(errors.ErrInvalidParam, "data cannot be empty")
	}

	decoded, err := hex.DecodeString(string(data))
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrDecryptFailed, "failed to decode hex")
	}

	return decoded, nil
}

// Sign Hex 不支持签名
func (h *HexCipher) Sign(ctx context.Context, data []byte) ([]byte, error) {
	return nil, errors.NewError(errors.ErrSignFailed, "Hex does not support signing")
}

// Verify Hex 不支持验签
func (h *HexCipher) Verify(ctx context.Context, data []byte, signature []byte) error {
	return errors.NewError(errors.ErrVerifyFailed, "Hex does not support verification")
}

// GetAlgorithm 获取算法类型
func (h *HexCipher) GetAlgorithm() CryptoAlgorithm {
	return Hex
}
