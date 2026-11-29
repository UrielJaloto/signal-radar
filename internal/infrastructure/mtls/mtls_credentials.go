package mtls

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"
)

const pairCheckInterval = 5 * time.Minute

type nowReader interface {
	Now() time.Time
}

func BuildServerConfig(files TLSFiles, clock nowReader) (*tls.Config, error) {
	config, roots, err := buildReloadingServerConfig(files, clock)
	if err != nil {
		return nil, err
	}
	config.ClientAuth = tls.RequireAndVerifyClientCert
	config.ClientCAs = roots
	return config, nil
}

func BuildProbeServerConfig(files TLSFiles, clock nowReader) (*tls.Config, error) {
	config, _, err := buildReloadingServerConfig(files, clock)
	return config, err
}

func BuildMutualClientConfig(files TLSFiles, serverName string, clock nowReader) (*tls.Config, error) {
	roots, err := readAuthority(files.CAFile)
	if err != nil {
		return nil, err
	}
	pair, err := newPairReloader(files, clock)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion: tls.VersionTLS13, RootCAs: roots, ServerName: serverName,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return pair.loadCertificate() },
	}, nil
}

func buildReloadingServerConfig(files TLSFiles, clock nowReader) (*tls.Config, *x509.CertPool, error) {
	roots, err := readAuthority(files.CAFile)
	if err != nil {
		return nil, nil, err
	}
	pair, err := newPairReloader(files, clock)
	if err != nil {
		return nil, nil, err
	}
	return &tls.Config{
		MinVersion:     tls.VersionTLS13,
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return pair.loadCertificate() },
	}, roots, nil
}

type pairReloader struct {
	files          TLSFiles
	clock          nowReader
	mutex          sync.Mutex
	certificate    *tls.Certificate
	certificatePEM []byte
	keyPEM         []byte
	nextCheck      time.Time
}

func newPairReloader(files TLSFiles, clock nowReader) (*pairReloader, error) {
	pair := &pairReloader{files: files, clock: clock}
	if _, err := pair.loadCertificate(); err != nil {
		return nil, err
	}
	return pair, nil
}

func (r *pairReloader) loadCertificate() (*tls.Certificate, error) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	now := r.clock.Now()
	if r.certificate != nil && now.Before(r.nextCheck) {
		return r.certificate, nil
	}
	r.nextCheck = now.Add(pairCheckInterval)
	certificatePEM, certificateError := os.ReadFile(r.files.CertificateFile)
	keyPEM, keyError := os.ReadFile(r.files.KeyFile)
	if err := errors.Join(certificateError, keyError); err != nil {
		return r.keepCurrent(fmt.Errorf("reading key pair: %w", err))
	}
	if r.certificate != nil && bytes.Equal(certificatePEM, r.certificatePEM) && bytes.Equal(keyPEM, r.keyPEM) {
		return r.certificate, nil
	}
	pair, err := tls.X509KeyPair(certificatePEM, keyPEM)
	if err != nil {
		return r.keepCurrent(fmt.Errorf("parsing key pair: %w", err))
	}
	r.certificate, r.certificatePEM, r.keyPEM = &pair, certificatePEM, keyPEM
	return r.certificate, nil
}

func (r *pairReloader) keepCurrent(err error) (*tls.Certificate, error) {
	if r.certificate == nil {
		return nil, err
	}
	return r.certificate, nil
}
