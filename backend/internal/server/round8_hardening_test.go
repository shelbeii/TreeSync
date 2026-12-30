package server

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeSelfSignedTestCertPair(t *testing.T, dir string) (caPath, certPath, keyPath string) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "treesync-test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatalf("MarshalECPrivateKey: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	caPath = filepath.Join(dir, "ca.crt")
	certPath = filepath.Join(dir, "server.crt")
	keyPath = filepath.Join(dir, "server.key")
	if err := os.WriteFile(caPath, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	return caPath, certPath, keyPath
}

func TestRound8_ConfigLoaderStrictYAMLAndConsoleClientAuth(t *testing.T) {
	tmp := t.TempDir()

	// 1. Unknown YAML field typo must be rejected loudly (KnownFields(true)).
	badYAML := filepath.Join(tmp, "typo.yaml")
	if err := os.WriteFile(badYAML, []byte(`
node_id: hq
cluster_secret: test-secret
unknown_typo_field: true
nodes:
  - id: hq
    role: root
    endpoint: http://127.0.0.1:27310
    db:
      driver: sqlite
      dsn: /tmp/hq.db
`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := LoadNodeFileConfig(badYAML); err == nil || !strings.Contains(err.Error(), "unknown_typo_field") {
		t.Fatalf("expected unknown YAML field error, got %v", err)
	}

	// 2. Invalid mode / conflicting mode=tree + graph section must be rejected.
	badModeYAML := filepath.Join(tmp, "bad_mode.yaml")
	if err := os.WriteFile(badModeYAML, []byte(`
node_id: hq
mode: tree
cluster_secret: test-secret
graph:
  nodes: {}
`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := LoadNodeFileConfig(badModeYAML); err == nil {
		t.Fatalf("expected mode=tree + graph section to be rejected")
	}

	// 3. BuildTLSConfigs must reject console_client_auth when tls.enabled=false (no silent fail-open).
	if _, _, err := (TLSConfig{Enabled: false, ConsoleClientAuth: true}).BuildTLSConfigs(); err == nil {
		t.Fatalf("expected BuildTLSConfigs error when console_client_auth=true with tls.enabled=false")
	}

	// 4. BuildTLSConfigs with console_client_auth=true and client_auth=false MUST populate ClientCAs on serverTLS
	//    while keeping data-plane ClientAuth=NoClientCert so console listener can clone and enforce RequireAndVerifyClientCert!
	caPath, certPath, keyPath := writeSelfSignedTestCertPair(t, tmp)
	serverTLS, _, err := (TLSConfig{
		Enabled:           true,
		CertFile:          certPath,
		KeyFile:           keyPath,
		CAFile:            caPath,
		ClientAuth:        false,
		ConsoleClientAuth: true,
	}).BuildTLSConfigs()
	if err != nil {
		t.Fatalf("BuildTLSConfigs: %v", err)
	}
	if serverTLS.ClientAuth != tls.NoClientCert {
		t.Fatalf("expected serverTLS.ClientAuth=NoClientCert when client_auth=false, got %v", serverTLS.ClientAuth)
	}
	if serverTLS.ClientCAs == nil {
		t.Fatalf("expected serverTLS.ClientCAs populated when console_client_auth=true")
	}
}
