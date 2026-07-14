package kalshi

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

// signer produces the authentication headers required by the Kalshi API.
//
// Kalshi signs requests with an RSA-PSS (SHA-256) signature over the string
// "<timestampMs><HTTP-METHOD><path>" and sends the API key id, the signature,
// and the timestamp as headers. A nil signer means no credentials were
// configured, in which case requests are sent unauthenticated.
type signer struct {
	apiKeyID   string
	privateKey *rsa.PrivateKey
}

// newSigner builds a signer from a key id and the path to a PEM-encoded RSA
// private key file. It returns (nil, nil) when no private key path is
// configured, in which case requests are sent unauthenticated.
func newSigner(apiKeyID, privateKeyPath string) (*signer, error) {
	if privateKeyPath == "" {
		return nil, nil
	}
	if apiKeyID == "" {
		return nil, errors.New("KALSHI_API_KEY_ID is required when KALSHI_PRIVATE_KEY is set")
	}

	key, err := loadPrivateKey(privateKeyPath)
	if err != nil {
		return nil, err
	}
	return &signer{apiKeyID: apiKeyID, privateKey: key}, nil
}

// loadPrivateKey reads a PEM-encoded RSA private key from the file at path.
func loadPrivateKey(path string) (*rsa.PrivateKey, error) {
	pemBytes, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read kalshi private key %q: %w", path, err)
	}
	block, _ := pem.Decode(pemBytes)
	if block == nil {
		return nil, fmt.Errorf("kalshi private key %q is not valid PEM", path)
	}
	return parseRSAPrivateKey(block.Bytes)
}

func parseRSAPrivateKey(der []byte) (*rsa.PrivateKey, error) {
	if key, err := x509.ParsePKCS1PrivateKey(der); err == nil {
		return key, nil
	}
	parsed, err := x509.ParsePKCS8PrivateKey(der)
	if err != nil {
		return nil, fmt.Errorf("parse kalshi private key: %w", err)
	}
	key, ok := parsed.(*rsa.PrivateKey)
	if !ok {
		return nil, errors.New("kalshi private key is not an RSA key")
	}
	return key, nil
}

// headers returns the signed authentication headers for an HTTP method and
// request path (the path must exclude any query string).
func (s *signer) headers(method, path string) (map[string]string, error) {
	timestamp := strconv.FormatInt(time.Now().UnixMilli(), 10)
	msg := timestamp + strings.ToUpper(method) + path

	digest := sha256.Sum256([]byte(msg))
	sig, err := rsa.SignPSS(rand.Reader, s.privateKey, crypto.SHA256, digest[:], &rsa.PSSOptions{
		SaltLength: rsa.PSSSaltLengthEqualsHash,
		Hash:       crypto.SHA256,
	})
	if err != nil {
		return nil, fmt.Errorf("sign kalshi request: %w", err)
	}

	return map[string]string{
		"KALSHI-ACCESS-KEY":       s.apiKeyID,
		"KALSHI-ACCESS-SIGNATURE": base64.StdEncoding.EncodeToString(sig),
		"KALSHI-ACCESS-TIMESTAMP": timestamp,
	}, nil
}

// apply sets the signed headers on an HTTP request.
func (s *signer) apply(req *http.Request, path string) error {
	if s == nil {
		return nil
	}
	hdrs, err := s.headers(req.Method, path)
	if err != nil {
		return err
	}
	for k, v := range hdrs {
		req.Header.Set(k, v)
	}
	return nil
}
