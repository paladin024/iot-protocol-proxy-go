// Package crypto 提供 RSA 加密实现
package crypto

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"fmt"

	"github.com/paladin/iot-protocol-proxy/internal/errors"
)

// RSACipher RSA 加密实现
type RSACipher struct {
	config     CryptoConfig
	publicKey  *rsa.PublicKey
	privateKey *rsa.PrivateKey
	bits       int
}

// NewRSACipher 创建 RSA 加密实例
func NewRSACipher(config CryptoConfig) (*RSACipher, error) {
	cipher := &RSACipher{
		config: config,
	}

	// 确定位数
	switch config.Algorithm {
	case RSA1024:
		cipher.bits = 1024
	case RSA2048:
		cipher.bits = 2048
	case RSA3072:
		cipher.bits = 3072
	case RSA4096:
		cipher.bits = 4096
	default:
		cipher.bits = 2048 // 默认 2048
	}

	// 加载公钥
	if config.PublicKey != "" {
		pubKey, err := parsePublicKey(config.PublicKey)
		if err != nil {
			return nil, errors.Wrap(err, errors.ErrEncryptFailed, "failed to parse public key")
		}
		cipher.publicKey = pubKey
	}

	// 加载私钥
	if config.PrivateKey != "" {
		privKey, err := parsePrivateKey(config.PrivateKey)
		if err != nil {
			return nil, errors.Wrap(err, errors.ErrDecryptFailed, "failed to parse private key")
		}
		cipher.privateKey = privKey
	}

	// 至少需要一个密钥
	if cipher.publicKey == nil && cipher.privateKey == nil {
		return nil, errors.NewError(errors.ErrInvalidParam,
			"RSA requires at least public key or private key")
	}

	return cipher, nil
}

// Encrypt 加密数据（使用公钥）
func (r *RSACipher) Encrypt(ctx context.Context, data []byte) ([]byte, error) {
	if r.publicKey == nil {
		return nil, errors.NewError(errors.ErrEncryptFailed, "public key is required for encryption")
	}

	if len(data) == 0 {
		return nil, errors.NewError(errors.ErrInvalidParam, "data cannot be empty")
	}

	// RSA 加密
	hash := sha256.New()
	ciphertext, err := rsa.EncryptOAEP(hash, rand.Reader, r.publicKey, data, nil)
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrEncryptFailed, "failed to encrypt with RSA")
	}

	// Base64 编码
	encoded := base64.StdEncoding.EncodeToString(ciphertext)
	return []byte(encoded), nil
}

// Decrypt 解密数据（使用私钥）
func (r *RSACipher) Decrypt(ctx context.Context, data []byte) ([]byte, error) {
	if r.privateKey == nil {
		return nil, errors.NewError(errors.ErrDecryptFailed, "private key is required for decryption")
	}

	if len(data) == 0 {
		return nil, errors.NewError(errors.ErrInvalidParam, "data cannot be empty")
	}

	// Base64 解码
	decoded, err := base64.StdEncoding.DecodeString(string(data))
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrDecryptFailed, "failed to decode base64")
	}

	// RSA 解密
	hash := sha256.New()
	plaintext, err := rsa.DecryptOAEP(hash, rand.Reader, r.privateKey, decoded, nil)
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrDecryptFailed, "failed to decrypt with RSA")
	}

	return plaintext, nil
}

// Sign 签名数据（使用私钥）
func (r *RSACipher) Sign(ctx context.Context, data []byte) ([]byte, error) {
	if r.privateKey == nil {
		return nil, errors.NewError(errors.ErrSignFailed, "private key is required for signing")
	}

	if len(data) == 0 {
		return nil, errors.NewError(errors.ErrInvalidParam, "data cannot be empty")
	}

	// 计算哈希
	hash := sha256.New()
	hash.Write(data)
	hashed := hash.Sum(nil)

	// RSA 签名
	signature, err := rsa.SignPKCS1v15(rand.Reader, r.privateKey, 0, hashed)
	if err != nil {
		return nil, errors.Wrap(err, errors.ErrSignFailed, "failed to sign with RSA")
	}

	// Base64 编码
	encoded := base64.StdEncoding.EncodeToString(signature)
	return []byte(encoded), nil
}

// Verify 验证签名（使用公钥）
func (r *RSACipher) Verify(ctx context.Context, data []byte, signature []byte) error {
	if r.publicKey == nil {
		return errors.NewError(errors.ErrVerifyFailed, "public key is required for verification")
	}

	if len(data) == 0 {
		return errors.NewError(errors.ErrInvalidParam, "data cannot be empty")
	}

	if len(signature) == 0 {
		return errors.NewError(errors.ErrInvalidParam, "signature cannot be empty")
	}

	// 计算哈希
	hash := sha256.New()
	hash.Write(data)
	hashed := hash.Sum(nil)

	// Base64 解码签名
	decoded, err := base64.StdEncoding.DecodeString(string(signature))
	if err != nil {
		return errors.Wrap(err, errors.ErrVerifyFailed, "failed to decode signature")
	}

	// RSA 验签
	err = rsa.VerifyPKCS1v15(r.publicKey, 0, hashed, decoded)
	if err != nil {
		return errors.Wrap(err, errors.ErrVerifyFailed, "signature verification failed")
	}

	return nil
}

// GetAlgorithm 获取算法类型
func (r *RSACipher) GetAlgorithm() CryptoAlgorithm {
	return r.config.Algorithm
}

// parsePublicKey 解析公钥
func parsePublicKey(keyData string) (*rsa.PublicKey, error) {
	// 尝试 PEM 解码
	block, _ := pem.Decode([]byte(keyData))
	if block != nil {
		// PEM 格式
		if block.Type == "RSA PUBLIC KEY" {
			return x509.ParsePKCS1PublicKey(block.Bytes)
		}
		if block.Type == "PUBLIC KEY" {
			pub, err := x509.ParsePKIXPublicKey(block.Bytes)
			if err != nil {
				return nil, err
			}
			return pub.(*rsa.PublicKey), nil
		}
		return nil, fmt.Errorf("unsupported PEM block type: %s", block.Type)
	}

	// 尝试 Base64 解码
	decoded, err := base64.StdEncoding.DecodeString(keyData)
	if err != nil {
		return nil, fmt.Errorf("failed to decode key: %w", err)
	}

	// 尝试解析 DER 格式
	pub, err := x509.ParsePKIXPublicKey(decoded)
	if err == nil {
		return pub.(*rsa.PublicKey), nil
	}

	// 尝试 PKCS1 格式
	return x509.ParsePKCS1PublicKey(decoded)
}

// parsePrivateKey 解析私钥
func parsePrivateKey(keyData string) (*rsa.PrivateKey, error) {
	// 尝试 PEM 解码
	block, _ := pem.Decode([]byte(keyData))
	if block != nil {
		// PEM 格式
		if block.Type == "RSA PRIVATE KEY" {
			return x509.ParsePKCS1PrivateKey(block.Bytes)
		}
		if block.Type == "PRIVATE KEY" {
			priv, err := x509.ParsePKCS8PrivateKey(block.Bytes)
			if err != nil {
				return nil, err
			}
			return priv.(*rsa.PrivateKey), nil
		}
		return nil, fmt.Errorf("unsupported PEM block type: %s", block.Type)
	}

	// 尝试 Base64 解码
	decoded, err := base64.StdEncoding.DecodeString(keyData)
	if err != nil {
		return nil, fmt.Errorf("failed to decode key: %w", err)
	}

	// 尝试解析 PKCS1 格式
	priv, err := x509.ParsePKCS1PrivateKey(decoded)
	if err == nil {
		return priv, nil
	}

	// 尝试解析 PKCS8 格式
	pkcs8Priv, err := x509.ParsePKCS8PrivateKey(decoded)
	if err == nil {
		return pkcs8Priv.(*rsa.PrivateKey), nil
	}

	return nil, fmt.Errorf("failed to parse private key")
}

// GenerateRSAKeyPair 生成 RSA 密钥对
func GenerateRSAKeyPair(bits int) (*rsa.PrivateKey, string, string, error) {
	// 生成私钥
	privateKey, err := rsa.GenerateKey(rand.Reader, bits)
	if err != nil {
		return nil, "", "", err
	}

	// 编码私钥为 PEM
	privateKeyPEM := pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(privateKey),
	})

	// 编码公钥为 PEM
	publicKeyBytes, err := x509.MarshalPKIXPublicKey(&privateKey.PublicKey)
	if err != nil {
		return nil, "", "", err
	}
	publicKeyPEM := pem.EncodeToMemory(&pem.Block{
		Type:  "PUBLIC KEY",
		Bytes: publicKeyBytes,
	})

	return privateKey, string(privateKeyPEM), string(publicKeyPEM), nil
}
