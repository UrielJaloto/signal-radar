//go:build integration

package e2e

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/clock"
)

const certificateLifetime = 24 * time.Hour

type certificateFiles struct {
	authority string
	bundle    string
	cert      string
	key       string
	pool      *x509.CertPool
	pair      tls.Certificate
}

func generateCertificates(directory, composeAuthority string) (certificateFiles, error) {
	authorityKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return certificateFiles{}, err
	}
	now := clock.NewClock().Now()
	authorityTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "signal-radar e2e authority"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(certificateLifetime), IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	authorityDER, err := x509.CreateCertificate(rand.Reader, authorityTemplate, authorityTemplate, &authorityKey.PublicKey, authorityKey)
	if err != nil {
		return certificateFiles{}, err
	}
	authority, _ := x509.ParseCertificate(authorityDER)
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return certificateFiles{}, err
	}
	leafTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "localhost"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(certificateLifetime),
		DNSNames: []string{"localhost"}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, authority, &leafKey.PublicKey, authorityKey)
	if err != nil {
		return certificateFiles{}, err
	}
	return writeCertificates(directory, composeAuthority, authorityDER, leafDER, leafKey)
}

func writeCertificates(directory, composeAuthority string, authorityDER, leafDER []byte, leafKey *ecdsa.PrivateKey) (certificateFiles, error) {
	keyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		return certificateFiles{}, err
	}
	compose, err := os.ReadFile(composeAuthority)
	if err != nil {
		return certificateFiles{}, err
	}
	authorityPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: authorityDER})
	files := certificateFiles{
		authority: filepath.Join(directory, "e2e-ca.crt"), bundle: filepath.Join(directory, "ca.crt"),
		cert: filepath.Join(directory, "tls.crt"), key: filepath.Join(directory, "tls.key"),
	}
	contents := map[string][]byte{
		files.authority: authorityPEM,
		files.bundle:    append(append([]byte{}, compose...), authorityPEM...),
		files.cert:      pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}),
		files.key:       pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}),
	}
	for path, content := range contents {
		if err := os.WriteFile(path, content, 0o600); err != nil {
			return certificateFiles{}, err
		}
	}
	files.pool = x509.NewCertPool()
	files.pool.AppendCertsFromPEM(contents[files.bundle])
	files.pair, err = tls.LoadX509KeyPair(files.cert, files.key)
	return files, err
}

func (c certificateFiles) clientConfig() *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: c.pool, Certificates: []tls.Certificate{c.pair}}
}

func (c certificateFiles) serverConfig() *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{c.pair}}
}
