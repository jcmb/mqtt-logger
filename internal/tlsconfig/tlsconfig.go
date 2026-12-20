package tlsconfig

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"path/filepath"
)

// TrustedBrokers require remote certificate validation by default when using TLS.
var TrustedBrokers = map[string]struct{}{
	"gradecontrol.net": {},
	"192.168.88.3":     {},
}

const (
	CACertName     = "ca.crt"
	ClientCertName = "client.crt"
	ClientKeyName  = "client.key"
)

// DefaultCertDir returns ~/.mqtt-logger/mqtt-certs.
func DefaultCertDir() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".mqtt-logger", "mqtt-certs"), nil
}

// Availability describes whether mTLS material is present and loadable.
type Availability struct {
	Available bool
	Message   string
	CertDir   string
}

// Check reports whether ca.crt, client.crt, and client.key exist and load.
func Check(certDir string) Availability {
	if certDir == "" {
		var err error
		certDir, err = DefaultCertDir()
		if err != nil {
			return Availability{false, fmt.Sprintf("resolve cert dir: %v", err), ""}
		}
	}
	ca := filepath.Join(certDir, CACertName)
	cert := filepath.Join(certDir, ClientCertName)
	key := filepath.Join(certDir, ClientKeyName)
	missing := make([]string, 0, 3)
	for _, p := range []struct {
		name, path string
	}{
		{CACertName, ca},
		{ClientCertName, cert},
		{ClientKeyName, key},
	} {
		if _, err := os.Stat(p.path); err != nil {
			missing = append(missing, p.name)
		}
	}
	if len(missing) > 0 {
		return Availability{
			Available: false,
			Message:   fmt.Sprintf("mTLS certs not found under %s (missing: %v)", certDir, missing),
			CertDir:   certDir,
		}
	}
	if _, err := LoadTLSConfig(certDir, false); err != nil {
		return Availability{
			Available: false,
			Message:   fmt.Sprintf("mTLS certs invalid under %s: %v", certDir, err),
			CertDir:   certDir,
		}
	}
	return Availability{
		Available: true,
		Message:   fmt.Sprintf("mTLS certs found under %s", certDir),
		CertDir:   certDir,
	}
}

// BrokerIsTrusted reports whether broker is in the trusted set.
func BrokerIsTrusted(broker string) bool {
	_, ok := TrustedBrokers[broker]
	return ok
}

// InsecureDefault returns true when broker cert verification should be skipped
// by default (lab brokers not in TrustedBrokers).
func InsecureDefault(broker string) bool {
	return !BrokerIsTrusted(broker)
}

// ResolveInsecure picks tls insecure mode: explicit flag wins, else broker default.
func ResolveInsecure(broker string, flag *bool) bool {
	if flag != nil {
		return *flag
	}
	return InsecureDefault(broker)
}

// LoadTLSConfig builds a tls.Config for MQTT mTLS.
func LoadTLSConfig(certDir string, insecure bool) (*tls.Config, error) {
	if certDir == "" {
		var err error
		certDir, err = DefaultCertDir()
		if err != nil {
			return nil, err
		}
	}
	caPEM, err := os.ReadFile(filepath.Join(certDir, CACertName))
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, fmt.Errorf("failed to parse %s", CACertName)
	}
	cert, err := tls.LoadX509KeyPair(
		filepath.Join(certDir, ClientCertName),
		filepath.Join(certDir, ClientKeyName),
	)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		RootCAs:            pool,
		Certificates:       []tls.Certificate{cert},
		InsecureSkipVerify: insecure, //nolint:gosec // intentional for lab brokers
		MinVersion:         tls.VersionTLS12,
	}, nil
}
