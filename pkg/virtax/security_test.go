package virtax_test

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"log/slog"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Arag0n1421/vx-k8s/pkg/virtax"
)

func TestRedactAttrAndJSONLogger(t *testing.T) {
	var buf bytes.Buffer
	logger := virtax.NewJSONLogger(&buf, slog.LevelInfo)
	logger.Info("auth check",
		slog.String("virtax_token", "vx_super_secret_123"),
		slog.String("authorization", "Bearer raw_header_token"),
		slog.String("header_val", "Bearer inline_bearer_value"),
		slog.String("client_secret", "shh"),
		slog.String("api_key", "k_live_999"),
		slog.String("node", "worker-1"),
	)
	out := buf.String()
	for _, leaked := range []string{"vx_super_secret_123", "raw_header_token", "inline_bearer_value", "shh", "k_live_999"} {
		if strings.Contains(out, leaked) {
			t.Fatalf("log leaked secret %q: %s", leaked, out)
		}
	}
	if !strings.Contains(out, `"node":"worker-1"`) {
		t.Fatalf("expected benign field preserved: %s", out)
	}
	if !strings.Contains(out, `[REDACTED]`) {
		t.Fatalf("expected [REDACTED] marker: %s", out)
	}
}

func TestLoadTokenModesAndSafety(t *testing.T) {
	dir := t.TempDir()
	tokPath := filepath.Join(dir, "token")
	if err := os.WriteFile(tokPath, []byte("  vx_file_tok_456 \n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// File mode (env unset).
	t.Setenv("VX_TEST_TOK", "")
	got, err := virtax.LoadToken("VX_TEST_TOK", tokPath)
	if err != nil || got != "vx_file_tok_456" {
		t.Fatalf("LoadToken file = (%q, %v), want (vx_file_tok_456, nil)", got, err)
	}

	// Env mode (file unset).
	t.Setenv("VX_TEST_TOK", "vx_env_tok_789")
	got, err = virtax.LoadToken("VX_TEST_TOK", "")
	if err != nil || got != "vx_env_tok_789" {
		t.Fatalf("LoadToken env = (%q, %v), want (vx_env_tok_789, nil)", got, err)
	}

	// Conflict when both are set.
	if _, err := virtax.LoadToken("VX_TEST_TOK", tokPath); err == nil {
		t.Fatal("expected error when both env var and token file are set")
	} else if strings.Contains(err.Error(), "vx_env_tok_789") || strings.Contains(err.Error(), "vx_file_tok_456") {
		t.Fatalf("error leaked secret: %v", err)
	}

	// Empty file fails with ErrEmptyToken.
	emptyPath := filepath.Join(dir, "empty")
	if err := os.WriteFile(emptyPath, []byte("   \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("VX_TEST_TOK", "")
	if _, err := virtax.LoadToken("VX_TEST_TOK", emptyPath); !errors.Is(err, virtax.ErrEmptyToken) {
		t.Fatalf("expected ErrEmptyToken, got %v", err)
	}

	// Directory rejected as non-regular.
	if _, err := virtax.LoadToken("VX_TEST_TOK", dir); err == nil {
		t.Fatal("expected error for directory token path")
	}

	// Oversized file rejected.
	bigPath := filepath.Join(dir, "big")
	if err := os.WriteFile(bigPath, bytes.Repeat([]byte("a"), virtax.MaxTokenFileBytes+1), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := virtax.LoadToken("VX_TEST_TOK", bigPath); err == nil {
		t.Fatal("expected error for oversized token file")
	}
}

func TestLoadTLSConfigCustomCAAndMTLS(t *testing.T) {
	// All empty -> (nil, nil).
	cfg, err := virtax.LoadTLSConfig("", "", "", "")
	if err != nil || cfg != nil {
		t.Fatalf("LoadTLSConfig empty = (%v, %v), want (nil, nil)", cfg, err)
	}

	dir := t.TempDir()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "virtax-cluster-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	caFile := filepath.Join(dir, "ca.pem")
	certFile := filepath.Join(dir, "client.pem")
	keyFile := filepath.Join(dir, "client-key.pem")
	if err := os.WriteFile(caFile, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(certFile, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err = virtax.LoadTLSConfig(caFile, certFile, keyFile, "virtax-control.internal")
	if err != nil || cfg == nil {
		t.Fatalf("LoadTLSConfig valid = (%v, %v), want non-nil", cfg, err)
	}
	if cfg.MinVersion != tls.VersionTLS12 {
		t.Fatalf("MinVersion = %x, want TLS 1.2", cfg.MinVersion)
	}
	if cfg.RootCAs == nil || len(cfg.Certificates) != 1 || cfg.ServerName != "virtax-control.internal" {
		t.Fatalf("unexpected TLS config fields: rootCAs=%v certs=%d sni=%q", cfg.RootCAs != nil, len(cfg.Certificates), cfg.ServerName)
	}

	// Partial mTLS pair rejected.
	if _, err := virtax.LoadTLSConfig(caFile, certFile, "", ""); err == nil {
		t.Fatal("expected error for partial mTLS pair")
	}

	// Invalid PEM rejected.
	badCA := filepath.Join(dir, "bad.pem")
	if err := os.WriteFile(badCA, []byte("not-a-pem"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := virtax.LoadTLSConfig(badCA, "", "", ""); err == nil {
		t.Fatal("expected error for invalid CA PEM")
	}
}
