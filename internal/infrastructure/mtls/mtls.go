package mtls

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
)

var ErrInvalidCertificateAuthority = errors.New("no certificate found in the ca file")

type TLSFiles struct {
	CAFile          string
	CertificateFile string
	KeyFile         string
}

func BuildClientConfig(files TLSFiles) (*tls.Config, error) {
	roots, err := readAuthority(files.CAFile)
	if err != nil {
		return nil, err
	}
	config := &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	if files.CertificateFile == "" {
		return config, nil
	}
	pair, err := tls.LoadX509KeyPair(files.CertificateFile, files.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("loading key pair: %w", err)
	}
	config.Certificates = []tls.Certificate{pair}
	return config, nil
}

func readAuthority(caFile string) (*x509.CertPool, error) {
	authority, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("reading ca file: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(authority) {
		return nil, ErrInvalidCertificateAuthority
	}
	return roots, nil
}
