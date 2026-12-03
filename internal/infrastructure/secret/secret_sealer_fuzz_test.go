package secret

import (
	"encoding/base64"
	"testing"

	"github.com/UrielJaloto/signal-radar/internal/services/signin"
)

func FuzzOpenSession(f *testing.F) {
	sealer := newTestSealer(f)
	sealed, err := sealer.SealSession(signin.Session{})
	if err != nil {
		f.Fatalf("SealSession: %v", err)
	}
	for _, seed := range []string{sealed, "", "not-base64!", sealed[:len(sealed)-2] + "AA"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, value string) {
		if _, err := sealer.OpenSealedSession(value); err != nil {
			return
		}
		tampered := flipLastByte(t, value)
		if _, err := sealer.OpenSealedSession(tampered); err == nil {
			t.Fatalf("OpenSealedSession accepted the tampered value %q", tampered)
		}
	})
}

func flipLastByte(t *testing.T, value string) string {
	t.Helper()
	raw, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil || len(raw) == 0 {
		t.Fatalf("an accepted value %q is not a non-empty seal", value)
	}
	raw[len(raw)-1] ^= 0x01
	return base64.RawURLEncoding.EncodeToString(raw)
}
