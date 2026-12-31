package virtax

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
)

const (
	// MaxTokenFileBytes bounds token file reads to prevent accidental DoS if
	// misconfigured to point at a large file or device.
	MaxTokenFileBytes = 16 * 1024
	// MaxCertFileBytes bounds PEM certificate/key file reads.
	MaxCertFileBytes = 256 * 1024
)

var sensitiveAttrKeys = []string{
	"token",
	"authorization",
	"password",
	"passwd",
	"secret",
	"bearer",
	"api_key",
	"apikey",
	"credential",
	"private_key",
}

// RedactAttr is a slog HandlerOptions.ReplaceAttr function that redacts
// sensitive keys and Bearer credential values so secrets never leak into logs.
func RedactAttr(_ []string, a slog.Attr) slog.Attr {
	keyLower := strings.ToLower(a.Key)
	for _, s := range sensitiveAttrKeys {
		if strings.Contains(keyLower, s) {
			return slog.String(a.Key, "[REDACTED]")
		}
	}
	if a.Value.Kind() == slog.KindString {
		v := a.Value.String()
		if len(v) >= 7 && strings.EqualFold(v[:7], "bearer ") {
			return slog.String(a.Key, "Bearer [REDACTED]")
		}
	}
	return a
}

// NewJSONLogger returns a structured JSON slog.Logger with automatic secret and
// Bearer token redaction via RedactAttr.
func NewJSONLogger(w io.Writer, level slog.Level) *slog.Logger {
	if w == nil {
		w = os.Stdout
	}
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level:       level,
		ReplaceAttr: RedactAttr,
	}))
}

// LoadToken resolves a Virtax bearer token from either an environment variable
// name or a secret file path (never raw CLI arguments exposed in `ps`).
// Setting both envVar (with a non-empty value) and filePath returns an error
// to prevent ambiguous credential precedence. Token contents are never
// included in returned error messages.
func LoadToken(envVar, filePath string) (string, error) {
	envVal := ""
	if envVar = strings.TrimSpace(envVar); envVar != "" {
		envVal = strings.TrimSpace(os.Getenv(envVar))
	}
	filePath = strings.TrimSpace(filePath)
	if envVal != "" && filePath != "" {
		return "", fmt.Errorf("virtax: token source conflict: both env var %q and --virtax-token-file are set", envVar)
	}
	if filePath != "" {
		info, err := os.Stat(filePath)
		if err != nil {
			return "", fmt.Errorf("virtax: stat token file %q: %w", filePath, err)
		}
		if !info.Mode().IsRegular() {
			return "", fmt.Errorf("virtax: token file %q must be a regular file", filePath)
		}
		if info.Size() > MaxTokenFileBytes {
			return "", fmt.Errorf("virtax: token file %q exceeds %d bytes", filePath, MaxTokenFileBytes)
		}
		f, err := os.Open(filePath)
		if err != nil {
			return "", fmt.Errorf("virtax: open token file %q: %w", filePath, err)
		}
		defer func() { _ = f.Close() }()
		raw, err := io.ReadAll(io.LimitReader(f, MaxTokenFileBytes+1))
		if err != nil {
			return "", fmt.Errorf("virtax: read token file %q: %w", filePath, err)
		}
		if len(raw) > MaxTokenFileBytes {
			return "", fmt.Errorf("virtax: token file %q exceeds %d bytes", filePath, MaxTokenFileBytes)
		}
		tok := strings.TrimSpace(string(raw))
		if tok == "" {
			return "", ErrEmptyToken
		}
		return tok, nil
	}
	return envVal, nil
}

func readBoundedRegularFile(path, label string, maxBytes int64) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("virtax: stat %s file %q: %w", label, path, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("virtax: %s file %q must be a regular file", label, path)
	}
	if info.Size() > maxBytes {
		return nil, fmt.Errorf("virtax: %s file %q exceeds %d bytes", label, path, maxBytes)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("virtax: open %s file %q: %w", label, path, err)
	}
	defer func() { _ = f.Close() }()
	raw, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("virtax: read %s file %q: %w", label, path, err)
	}
	if int64(len(raw)) > maxBytes {
		return nil, fmt.Errorf("virtax: %s file %q exceeds %d bytes", label, path, maxBytes)
	}
	return raw, nil
}

// LoadTLSConfig builds a TLS 1.2+ configuration supporting self-signed Virtax
// cluster CAs (e.g. .virtax-state/ca.pem minted by virtax-install), optional
// mTLS client keypairs, and optional TLS SNI ServerName overrides (useful when
// dialing 127.0.0.1:7400 against a cluster certificate). Returns (nil, nil)
// when all parameters are empty so callers keep default system WebPKI TLS.
func LoadTLSConfig(caCertPath, clientCertPath, clientKeyPath, serverName string) (*tls.Config, error) {
	caCertPath = strings.TrimSpace(caCertPath)
	clientCertPath = strings.TrimSpace(clientCertPath)
	clientKeyPath = strings.TrimSpace(clientKeyPath)
	serverName = strings.TrimSpace(serverName)

	if caCertPath == "" && clientCertPath == "" && clientKeyPath == "" && serverName == "" {
		return nil, nil
	}
	if (clientCertPath == "") != (clientKeyPath == "") {
		return nil, fmt.Errorf("virtax: both client cert and client key must be provided together for mTLS")
	}

	cfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: serverName,
	}

	if caCertPath != "" {
		pemBytes, err := readBoundedRegularFile(caCertPath, "CA certificate", MaxCertFileBytes)
		if err != nil {
			return nil, err
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("virtax: CA certificate file %q contains no valid PEM certificates", caCertPath)
		}
		cfg.RootCAs = pool
	}

	if clientCertPath != "" {
		certPEM, err := readBoundedRegularFile(clientCertPath, "client certificate", MaxCertFileBytes)
		if err != nil {
			return nil, err
		}
		keyPEM, err := readBoundedRegularFile(clientKeyPath, "client private key", MaxCertFileBytes)
		if err != nil {
			return nil, err
		}
		pair, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			return nil, fmt.Errorf("virtax: parse mTLS client keypair (%q): %w", clientCertPath, err)
		}
		cfg.Certificates = []tls.Certificate{pair}
	}

	return cfg, nil
}
