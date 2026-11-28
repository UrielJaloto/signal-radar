package mtls

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type pemFiles struct {
	certificate string
	key         string
}

func writePEM(t *testing.T, path, kind string, content []byte) {
	t.Helper()
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: content}), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func writeSelfSigned(t *testing.T, directory string) pemFiles {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "radar-test"}, IsCA: true, BasicConstraintsValid: true,
		NotBefore: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), NotAfter: time.Date(2036, 1, 1, 0, 0, 0, 0, time.UTC),
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	certificate, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	encodedKey, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}
	files := pemFiles{certificate: filepath.Join(directory, "tls.crt"), key: filepath.Join(directory, "tls.key")}
	writePEM(t, files.certificate, "CERTIFICATE", certificate)
	writePEM(t, files.key, "EC PRIVATE KEY", encodedKey)
	return files
}

func TestBuildClientConfig_Cases(t *testing.T) {
	directory := t.TempDir()
	files := writeSelfSigned(t, directory)
	authorityOnly, err := BuildClientConfig(TLSFiles{CAFile: files.certificate})
	if err != nil || authorityOnly.RootCAs == nil || len(authorityOnly.Certificates) != 0 || authorityOnly.MinVersion == 0 {
		t.Fatalf("config = %+v, error = %v", authorityOnly, err)
	}
	withPair, err := BuildClientConfig(TLSFiles{CAFile: files.certificate, CertificateFile: files.certificate, KeyFile: files.key})
	if err != nil || len(withPair.Certificates) != 1 {
		t.Fatalf("config = %+v, error = %v", withPair, err)
	}
	if _, err := BuildClientConfig(TLSFiles{CAFile: filepath.Join(directory, "absent.pem")}); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("error = %v, want %v", err, os.ErrNotExist)
	}
}

func TestBuildClientConfig_Invalid(t *testing.T) {
	directory := t.TempDir()
	files := writeSelfSigned(t, directory)
	if _, err := BuildClientConfig(TLSFiles{CAFile: files.key}); !errors.Is(err, ErrInvalidCertificateAuthority) {
		t.Fatalf("error = %v, want %v", err, ErrInvalidCertificateAuthority)
	}
	if _, err := BuildClientConfig(TLSFiles{CAFile: files.certificate, CertificateFile: files.certificate, KeyFile: filepath.Join(directory, "absent.key")}); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("error = %v, want %v", err, os.ErrNotExist)
	}
}
