package secret

import (
	"crypto/aes"
	"crypto/cipher"
	"errors"
	"fmt"
	"io"
)

const (
	keyBytes                   = 32
	PurposeLogin               = "login"
	PurposeSession             = "session"
	PurposeRuleSecretStorage   = "rule-secret-storage"
	PurposeRuleSecretTransport = "rule-secret-transport"
)

var (
	ErrInvalidKeySize   = errors.New("invalid key size")
	ErrDecryptionFailed = errors.New("decryption failed")
)

type Cipher struct {
	aead    cipher.AEAD
	purpose []byte
	random  io.Reader
}

func NewCipher(key []byte, purpose string, random io.Reader) (Cipher, error) {
	if len(key) != keyBytes {
		return Cipher{}, ErrInvalidKeySize
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return Cipher{}, err
	}
	aead, err := cipher.NewGCM(block)
	return Cipher{aead: aead, purpose: []byte(purpose), random: random}, err
}

func (c Cipher) Encrypt(plain []byte) ([]byte, error) {
	nonce := make([]byte, c.aead.NonceSize(), c.aead.NonceSize()+len(plain)+c.aead.Overhead())
	if _, err := io.ReadFull(c.random, nonce); err != nil {
		return nil, fmt.Errorf("reading nonce: %w", err)
	}
	return c.aead.Seal(nonce, nonce, plain, c.purpose), nil
}

func (c Cipher) Decrypt(sealed []byte) ([]byte, error) {
	if len(sealed) < c.aead.NonceSize()+c.aead.Overhead() {
		return nil, ErrDecryptionFailed
	}
	nonce, body := sealed[:c.aead.NonceSize()], sealed[c.aead.NonceSize():]
	plain, err := c.aead.Open(nil, nonce, body, c.purpose)
	if err != nil {
		return nil, ErrDecryptionFailed
	}
	return plain, nil
}
