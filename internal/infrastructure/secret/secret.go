package secret

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"strconv"

	"github.com/UrielJaloto/signal-radar/internal/domain/apikey"
)

const (
	secretBytes     = 32
	signaturePrefix = "v1="
)

type Issuer struct {
	random io.Reader
}

func NewIssuer(random io.Reader) Issuer {
	return Issuer{random: random}
}

func (i Issuer) IssueSecret() (string, error) {
	return i.readEncodedBytes()
}

func (i Issuer) IssueToken() (string, []byte, error) {
	encoded, err := i.readEncodedBytes()
	if err != nil {
		return "", nil, err
	}
	token := apikey.TokenPrefix + encoded
	return token, i.HashToken(token), nil
}

func (i Issuer) HashToken(token string) []byte {
	sum := sha256.Sum256([]byte(token))
	return sum[:]
}

func (i Issuer) readEncodedBytes() (string, error) {
	buffer := make([]byte, secretBytes)
	if _, err := io.ReadFull(i.random, buffer); err != nil {
		return "", fmt.Errorf("reading random bytes: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(buffer), nil
}

func CompareHashes(first, second []byte) bool {
	return subtle.ConstantTimeCompare(first, second) == 1
}

func SignPayload(secret string, timestamp int64, body []byte) string {
	authenticator := hmac.New(sha256.New, []byte(secret))
	authenticator.Write([]byte(strconv.FormatInt(timestamp, 10) + "."))
	authenticator.Write(body)
	return signaturePrefix + hex.EncodeToString(authenticator.Sum(nil))
}
