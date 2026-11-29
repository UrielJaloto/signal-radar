package mtls

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

var (
	validFrom  = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	validUntil = time.Date(2036, 1, 1, 0, 0, 0, 0, time.UTC)
)

type fakeClock struct {
	mutex sync.Mutex
	now   time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.now
}

func (c *fakeClock) Advance(duration time.Duration) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.now = c.now.Add(duration)
}

type testAuthority struct {
	certificate *x509.Certificate
	key         *ecdsa.PrivateKey
	file        string
}

func newTestAuthority(t *testing.T, directory string) testAuthority {
	t.Helper()
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "radar-ca"}, IsCA: true, BasicConstraintsValid: true,
		NotBefore: validFrom, NotAfter: validUntil, KeyUsage: x509.KeyUsageCertSign,
	}
	raw, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create authority: %v", err)
	}
	certificate, _ := x509.ParseCertificate(raw)
	file := filepath.Join(directory, "ca.crt")
	writePEM(t, file, "CERTIFICATE", raw)
	return testAuthority{certificate: certificate, key: key, file: file}
}

func (a testAuthority) issue(t *testing.T, directory string, serial int64) TLSFiles {
	t.Helper()
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: "localhost"}, DNSNames: []string{"localhost"},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, NotBefore: validFrom, NotAfter: validUntil,
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	raw, err := x509.CreateCertificate(rand.Reader, template, a.certificate, &key.PublicKey, a.key)
	if err != nil {
		t.Fatalf("issue certificate: %v", err)
	}
	encodedKey, _ := x509.MarshalECPrivateKey(key)
	files := TLSFiles{CAFile: a.file, CertificateFile: filepath.Join(directory, "tls.crt"), KeyFile: filepath.Join(directory, "tls.key")}
	writePEM(t, files.CertificateFile, "CERTIFICATE", raw)
	writePEM(t, files.KeyFile, "EC PRIVATE KEY", encodedKey)
	return files
}

type handshakeResult struct {
	peerSerial  int64
	serverError error
}

func handshake(t *testing.T, serverConfig, clientConfig *tls.Config) handshakeResult {
	t.Helper()
	listener, err := tls.Listen("tcp", "127.0.0.1:0", serverConfig)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()
	serverDone := make(chan error, 1)
	go func() {
		connection, err := listener.Accept()
		if err != nil {
			serverDone <- err
			return
		}
		defer connection.Close()
		serverDone <- connection.(*tls.Conn).Handshake()
	}()
	connection, err := tls.Dial("tcp", listener.Addr().String(), clientConfig)
	if err != nil {
		return handshakeResult{serverError: errors.Join(err, <-serverDone)}
	}
	defer connection.Close()
	serial := connection.ConnectionState().PeerCertificates[0].SerialNumber.Int64()
	return handshakeResult{peerSerial: serial, serverError: <-serverDone}
}

func newMutualPair(t *testing.T) (testAuthority, TLSFiles, TLSFiles, *fakeClock) {
	t.Helper()
	authority := newTestAuthority(t, t.TempDir())
	return authority, authority.issue(t, t.TempDir(), 2), authority.issue(t, t.TempDir(), 3), &fakeClock{now: validFrom}
}

func TestBuildServerConfig_RejectsClientWithoutCertificate(t *testing.T) {
	authority, serverFiles, _, clock := newMutualPair(t)
	serverConfig, err := BuildServerConfig(serverFiles, clock)
	if err != nil {
		t.Fatalf("server config error = %v", err)
	}
	roots, _ := readAuthority(authority.file)
	result := handshake(t, serverConfig, &tls.Config{RootCAs: roots, ServerName: "localhost", MinVersion: tls.VersionTLS13})
	if result.serverError == nil || serverConfig.ClientAuth != tls.RequireAndVerifyClientCert || serverConfig.MinVersion != tls.VersionTLS13 {
		t.Fatalf("result = %+v", result)
	}
}

func TestBuildMutualClientConfig_AcceptsSignedClient(t *testing.T) {
	_, serverFiles, clientFiles, clock := newMutualPair(t)
	serverConfig, _ := BuildServerConfig(serverFiles, clock)
	clientConfig, err := BuildMutualClientConfig(clientFiles, "localhost", clock)
	if err != nil {
		t.Fatalf("client config error = %v", err)
	}
	if result := handshake(t, serverConfig, clientConfig); result.serverError != nil || result.peerSerial != 2 {
		t.Fatalf("result = %+v", result)
	}
}

func TestBuildProbeServerConfig_AcceptsClientWithoutCertificate(t *testing.T) {
	authority, serverFiles, _, clock := newMutualPair(t)
	probeConfig, err := BuildProbeServerConfig(serverFiles, clock)
	if err != nil {
		t.Fatalf("probe config error = %v", err)
	}
	roots, _ := readAuthority(authority.file)
	if result := handshake(t, probeConfig, &tls.Config{RootCAs: roots, ServerName: "localhost"}); result.serverError != nil {
		t.Fatalf("result = %+v", result)
	}
}

func TestBuildServerConfig_ReloadsRenewedPair(t *testing.T) {
	authority, serverFiles, clientFiles, clock := newMutualPair(t)
	serverConfig, _ := BuildServerConfig(serverFiles, clock)
	clientConfig, _ := BuildMutualClientConfig(clientFiles, "localhost", clock)
	renewed := authority.issue(t, t.TempDir(), 9)
	for _, pair := range [][2]string{{renewed.CertificateFile, serverFiles.CertificateFile}, {renewed.KeyFile, serverFiles.KeyFile}} {
		content, _ := os.ReadFile(pair[0])
		_ = os.WriteFile(pair[1], content, 0o600)
	}
	if result := handshake(t, serverConfig, clientConfig); result.peerSerial != 2 {
		t.Fatalf("before the interval serial = %d", result.peerSerial)
	}
	clock.Advance(5 * time.Minute)
	if result := handshake(t, serverConfig, clientConfig); result.serverError != nil || result.peerSerial != 9 {
		t.Fatalf("after the interval result = %+v", result)
	}
}

func TestPairReloader_KeepsCurrentOnBrokenRenewal(t *testing.T) {
	_, serverFiles, _, clock := newMutualPair(t)
	pair, err := newPairReloader(serverFiles, clock)
	if err != nil {
		t.Fatalf("reloader error = %v", err)
	}
	first, _ := pair.loadCertificate()
	clock.Advance(5 * time.Minute)
	if same, err := pair.loadCertificate(); err != nil || same != first {
		t.Fatalf("unchanged files reloaded: %v", err)
	}
	_ = os.WriteFile(serverFiles.KeyFile, []byte("broken"), 0o600)
	clock.Advance(5 * time.Minute)
	if kept, err := pair.loadCertificate(); err != nil || kept != first {
		t.Fatalf("broken key replaced the pair: %v", err)
	}
	_ = os.Remove(serverFiles.KeyFile)
	clock.Advance(5 * time.Minute)
	if kept, err := pair.loadCertificate(); err != nil || kept != first {
		t.Fatalf("missing key replaced the pair: %v", err)
	}
}

func TestBuildCredentials_Errors(t *testing.T) {
	_, serverFiles, _, clock := newMutualPair(t)
	missingAuthority := serverFiles
	missingAuthority.CAFile = filepath.Join(t.TempDir(), "absent.crt")
	brokenPair := serverFiles
	brokenPair.KeyFile = serverFiles.CertificateFile
	missingPair := serverFiles
	missingPair.KeyFile = filepath.Join(t.TempDir(), "absent.key")
	for _, files := range []TLSFiles{missingAuthority, brokenPair, missingPair} {
		if _, err := BuildServerConfig(files, clock); err == nil {
			t.Fatalf("server config accepted %+v", files)
		}
		if _, err := BuildMutualClientConfig(files, "localhost", clock); err == nil {
			t.Fatalf("client config accepted %+v", files)
		}
	}
}
