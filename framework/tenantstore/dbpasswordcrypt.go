package tenantstore

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/pbkdf2"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
)

// Ciphertext markers written by mpilotv2 CryptUtil (encryptWithPrefix / encrypt).
const (
	// dbPasswordGCMPrefix marks AES/GCM/NoPadding ciphertext. Payload is base64(IV || ciphertext || tag).
	dbPasswordGCMPrefix = "AESGCM:v2:"
	// dbPasswordLegacyECBPrefix marks legacy AES/ECB/PKCS5Padding ciphertext.
	dbPasswordLegacyECBPrefix = "AES:"

	dbPasswordGCMNonceSize  = 12
	dbPasswordGCMTagSize    = 16
	dbPasswordKDFIterations = 65536
	dbPasswordKeySizeBytes  = 32
)

var (
	errDBPasswordKeyNotConfigured = errors.New("tenant db_password is encrypted but tenant_store.encryption_password and encryption_salt are not configured")
	errDBPasswordPayloadTooShort  = errors.New("encrypted tenant db_password payload is too short")
	errDBPasswordInvalidPadding   = errors.New("encrypted tenant db_password has invalid padding")
)

// DBPasswordDecryptor decrypts tenants.db_password values written by mpilotv2.
//
// The AES key is derived exactly as mpilotv2 CryptUtil does:
// PBKDF2-HMAC-SHA256(encryption.password, encryption.salt, 65536 iterations, 256 bits).
// Values without a known ciphertext prefix are plaintext and are returned unchanged.
//
// The zero value accepts plaintext passwords only.
type DBPasswordDecryptor struct {
	block cipher.Block
}

// NewDBPasswordDecryptor derives the AES key from the mpilotv2 encryption password and salt.
// When both are empty, the returned decryptor accepts plaintext passwords only.
func NewDBPasswordDecryptor(encryptionPassword, encryptionSalt string) (*DBPasswordDecryptor, error) {
	if encryptionPassword == "" && encryptionSalt == "" {
		return &DBPasswordDecryptor{}, nil
	}
	if encryptionPassword == "" || encryptionSalt == "" {
		return nil, errors.New("encryption_password and encryption_salt must both be set")
	}
	key, err := pbkdf2.Key(sha256.New, encryptionPassword, []byte(encryptionSalt), dbPasswordKDFIterations, dbPasswordKeySizeBytes)
	if err != nil {
		return nil, fmt.Errorf("failed to derive tenant db_password key: %w", err)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("failed to create tenant db_password cipher: %w", err)
	}
	return &DBPasswordDecryptor{block: block}, nil
}

// Decrypt returns the plaintext password for a stored tenants.db_password value.
func (d *DBPasswordDecryptor) Decrypt(storedValue string) (string, error) {
	switch {
	case strings.HasPrefix(storedValue, dbPasswordGCMPrefix):
		return d.decryptGCM(strings.TrimPrefix(storedValue, dbPasswordGCMPrefix))
	case strings.HasPrefix(storedValue, dbPasswordLegacyECBPrefix):
		return d.decryptLegacyECB(strings.TrimPrefix(storedValue, dbPasswordLegacyECBPrefix))
	default:
		return storedValue, nil
	}
}

func (d *DBPasswordDecryptor) decryptGCM(encoded string) (string, error) {
	if d.block == nil {
		return "", errDBPasswordKeyNotConfigured
	}
	payload, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return "", fmt.Errorf("invalid base64 in encrypted tenant db_password: %w", err)
	}
	if len(payload) < dbPasswordGCMNonceSize+dbPasswordGCMTagSize {
		return "", errDBPasswordPayloadTooShort
	}
	aead, err := cipher.NewGCM(d.block)
	if err != nil {
		return "", fmt.Errorf("failed to create GCM for tenant db_password: %w", err)
	}
	nonce := payload[:dbPasswordGCMNonceSize]
	sealed := payload[dbPasswordGCMNonceSize:]
	plaintext, err := aead.Open(nil, nonce, sealed, nil)
	if err != nil {
		return "", fmt.Errorf("failed to authenticate encrypted tenant db_password: %w", err)
	}
	return string(plaintext), nil
}

func (d *DBPasswordDecryptor) decryptLegacyECB(encoded string) (string, error) {
	if d.block == nil {
		return "", errDBPasswordKeyNotConfigured
	}
	ciphertext, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return "", fmt.Errorf("invalid base64 in legacy encrypted tenant db_password: %w", err)
	}
	blockSize := d.block.BlockSize()
	if len(ciphertext) == 0 || len(ciphertext)%blockSize != 0 {
		return "", errors.New("legacy encrypted tenant db_password has invalid length")
	}
	plaintext := make([]byte, len(ciphertext))
	for offset := 0; offset < len(ciphertext); offset += blockSize {
		d.block.Decrypt(plaintext[offset:offset+blockSize], ciphertext[offset:offset+blockSize])
	}
	unpadded, err := removePKCS5Padding(plaintext, blockSize)
	if err != nil {
		return "", err
	}
	return string(unpadded), nil
}

// removePKCS5Padding strips PKCS#5/#7 padding and rejects malformed padding.
func removePKCS5Padding(data []byte, blockSize int) ([]byte, error) {
	if len(data) == 0 {
		return nil, errDBPasswordInvalidPadding
	}
	padLen := int(data[len(data)-1])
	if padLen == 0 || padLen > blockSize || padLen > len(data) {
		return nil, errDBPasswordInvalidPadding
	}
	for _, padByte := range data[len(data)-padLen:] {
		if int(padByte) != padLen {
			return nil, errDBPasswordInvalidPadding
		}
	}
	return data[:len(data)-padLen], nil
}
