package secret

import (
	"encoding/base64"
	"encoding/json"
	"fmt"

	"github.com/UrielJaloto/signal-radar/internal/services/signin"
)

type Sealer struct {
	loginCipher   Cipher
	sessionCipher Cipher
}

func NewSealer(loginCipher, sessionCipher Cipher) Sealer {
	return Sealer{loginCipher: loginCipher, sessionCipher: sessionCipher}
}

func (s Sealer) SealLogin(state signin.LoginState) (string, error) {
	return encryptValue(s.loginCipher, state)
}

func (s Sealer) OpenLogin(value string) (signin.LoginState, error) {
	return openValue[signin.LoginState](s.loginCipher, value)
}

func (s Sealer) SealSession(session signin.Session) (string, error) {
	return encryptValue(s.sessionCipher, session)
}

func (s Sealer) OpenSealedSession(value string) (signin.Session, error) {
	return openValue[signin.Session](s.sessionCipher, value)
}

func encryptValue(cipher Cipher, value any) (string, error) {
	plain, err := json.Marshal(value)
	if err != nil {
		return "", fmt.Errorf("encoding sealed value: %w", err)
	}
	sealed, err := cipher.Encrypt(plain)
	if err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(sealed), nil
}

func openValue[T any](cipher Cipher, value string) (T, error) {
	var opened T
	sealed, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil {
		return opened, ErrDecryptionFailed
	}
	plain, err := cipher.Decrypt(sealed)
	if err != nil {
		return opened, err
	}
	if err := json.Unmarshal(plain, &opened); err != nil {
		return opened, ErrDecryptionFailed
	}
	return opened, nil
}
