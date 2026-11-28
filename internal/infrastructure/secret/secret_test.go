package secret

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"regexp"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/services/signin"
)

var (
	errRandom     = errors.New("random failed")
	tokenPattern  = regexp.MustCompile(`^rk_[A-Za-z0-9_-]{43}$`)
	sealedPattern = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)
	testKey       = bytes.Repeat([]byte{7}, 32)
)

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) {
	return 0, errRandom
}

func newTestCipher(t *testing.T, purpose string) Cipher {
	t.Helper()
	cipher, err := NewCipher(testKey, purpose, rand.Reader)
	if err != nil {
		t.Fatalf("NewCipher: %v", err)
	}
	return cipher
}

func newTestSealer(t *testing.T) Sealer {
	t.Helper()
	return NewSealer(newTestCipher(t, PurposeLogin), newTestCipher(t, PurposeSession))
}

func TestIssuer_IssueToken_Format(t *testing.T) {
	issuer := NewIssuer(rand.Reader)
	seen := map[string]bool{}
	for range 1000 {
		token, hash, err := issuer.IssueToken()
		if err != nil || !tokenPattern.MatchString(token) || !bytes.Equal(hash, issuer.HashToken(token)) || seen[token] {
			t.Fatalf("token = %s, error = %v", token, err)
		}
		seen[token] = true
	}
}

func TestIssuer_IssueSecret_Length(t *testing.T) {
	secret, err := NewIssuer(rand.Reader).IssueSecret()
	decoded, decodeError := base64.RawURLEncoding.DecodeString(secret)
	if err != nil || len(secret) != 43 || decodeError != nil || len(decoded) != 32 {
		t.Fatalf("secret = %s, error = %v", secret, err)
	}
}

func TestIssuer_IssueSecret_RandomFailure(t *testing.T) {
	if _, err := NewIssuer(failingReader{}).IssueSecret(); !errors.Is(err, errRandom) {
		t.Fatalf("error = %v, want %v", err, errRandom)
	}
}

func TestIssuer_IssueToken_RandomFailure(t *testing.T) {
	if _, _, err := NewIssuer(failingReader{}).IssueToken(); !errors.Is(err, errRandom) {
		t.Fatalf("error = %v, want %v", err, errRandom)
	}
}

func TestIssuer_HashToken_KnownVector(t *testing.T) {
	hash := NewIssuer(rand.Reader).HashToken("abc")
	if hex.EncodeToString(hash) != "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad" {
		t.Fatalf("hash = %x", hash)
	}
}

func TestCompareHashes_Cases(t *testing.T) {
	if !CompareHashes([]byte{1, 2}, []byte{1, 2}) || CompareHashes([]byte{1, 2}, []byte{1, 3}) || CompareHashes([]byte{1}, []byte{1, 2}) {
		t.Fatal("CompareHashes gave a wrong answer")
	}
}

func TestSignPayload_KnownVector(t *testing.T) {
	authenticator := hmac.New(sha256.New, []byte("key"))
	authenticator.Write([]byte("1700000000.{}"))
	if signature := SignPayload("key", 1700000000, []byte("{}")); signature != "v1="+hex.EncodeToString(authenticator.Sum(nil)) {
		t.Fatalf("signature = %s", signature)
	}
}

func TestCipher_RoundTrip(t *testing.T) {
	cipher := newTestCipher(t, PurposeRuleSecretStorage)
	for _, size := range []int{0, 1, 4096} {
		plain := bytes.Repeat([]byte{9}, size)
		first, firstError := cipher.Encrypt(plain)
		second, secondError := cipher.Encrypt(plain)
		opened, openError := cipher.Decrypt(first)
		if firstError != nil || secondError != nil || openError != nil || !bytes.Equal(opened, plain) || bytes.Equal(first, second) {
			t.Fatalf("size %d: opened = %d bytes, errors = %v %v %v", size, len(opened), firstError, secondError, openError)
		}
	}
}

func TestCipher_Encrypt_RandomFailure(t *testing.T) {
	cipher, _ := NewCipher(testKey, PurposeLogin, failingReader{})
	if _, err := cipher.Encrypt([]byte("plain")); !errors.Is(err, errRandom) {
		t.Fatalf("error = %v, want %v", err, errRandom)
	}
}

func TestCipher_Decrypt_Tampered(t *testing.T) {
	cipher := newTestCipher(t, PurposeLogin)
	sealed, _ := cipher.Encrypt([]byte("plain"))
	sealed[len(sealed)-1] ^= 1
	for _, input := range [][]byte{sealed, make([]byte, 5)} {
		if _, err := cipher.Decrypt(input); !errors.Is(err, ErrDecryptionFailed) {
			t.Fatalf("error = %v, want %v", err, ErrDecryptionFailed)
		}
	}
}

func TestNewCipher_KeySize(t *testing.T) {
	if _, err := NewCipher(make([]byte, 16), PurposeLogin, rand.Reader); !errors.Is(err, ErrInvalidKeySize) {
		t.Fatalf("error = %v, want %v", err, ErrInvalidKeySize)
	}
}

func TestCipher_Decrypt_OtherPurpose(t *testing.T) {
	sealed, _ := newTestCipher(t, PurposeLogin).Encrypt([]byte("plain"))
	if _, err := newTestCipher(t, PurposeSession).Decrypt(sealed); !errors.Is(err, ErrDecryptionFailed) {
		t.Fatalf("error = %v, want %v", err, ErrDecryptionFailed)
	}
}

func TestSealer_SealLogin_RoundTrip(t *testing.T) {
	sealer := newTestSealer(t)
	state := signin.LoginState{State: "s", Nonce: "n", CodeVerifier: "v", ExpiresAt: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)}
	sealed, err := sealer.SealLogin(state)
	opened, openError := sealer.OpenLogin(sealed)
	if err != nil || openError != nil || opened != state || !sealedPattern.MatchString(sealed) {
		t.Fatalf("opened = %+v, errors = %v %v", opened, err, openError)
	}
}

func TestSealer_SealSession_RoundTrip(t *testing.T) {
	sealer := newTestSealer(t)
	session := signin.Session{SessionID: "id", UserID: "user", Email: "ana@example.com", CSRFToken: "csrf", ExpiresAt: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)}
	sealed, err := sealer.SealSession(session)
	opened, openError := sealer.OpenSealedSession(sealed)
	if err != nil || openError != nil || opened != session {
		t.Fatalf("opened = %+v, errors = %v %v", opened, err, openError)
	}
}

func TestSealer_OpenLogin_Invalid(t *testing.T) {
	sealer := newTestSealer(t)
	randomSealed := make([]byte, 64)
	_, _ = rand.Read(randomSealed)
	session, _ := sealer.SealSession(signin.Session{SessionID: "id"})
	for _, value := range []string{"!!", base64.RawURLEncoding.EncodeToString(randomSealed), session} {
		if _, err := sealer.OpenLogin(value); !errors.Is(err, ErrDecryptionFailed) {
			t.Fatalf("value %q: error = %v, want %v", value, err, ErrDecryptionFailed)
		}
	}
}

func TestSealer_OpenLogin_NotJSON(t *testing.T) {
	cipher := newTestCipher(t, PurposeLogin)
	sealed, _ := cipher.Encrypt([]byte("not json"))
	if _, err := NewSealer(cipher, cipher).OpenLogin(base64.RawURLEncoding.EncodeToString(sealed)); !errors.Is(err, ErrDecryptionFailed) {
		t.Fatalf("error = %v, want %v", err, ErrDecryptionFailed)
	}
}

func TestSealValue_Failures(t *testing.T) {
	if _, err := encryptValue(newTestCipher(t, PurposeLogin), make(chan int)); err == nil {
		t.Fatal("sealing an unencodable value succeeded")
	}
	cipher, _ := NewCipher(testKey, PurposeLogin, failingReader{})
	if _, err := encryptValue(cipher, signin.Session{}); !errors.Is(err, errRandom) {
		t.Fatalf("error = %v, want %v", err, errRandom)
	}
}
