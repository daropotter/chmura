package identity

import (
	"crypto"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"
)

const nodeCertificateLifetime = 30 * 24 * time.Hour

// NodeIdentityURI is the subject alternative name of an enrolled node.
func NodeIdentityURI(nodeID string) *url.URL {
	return &url.URL{Scheme: "urn", Opaque: "chmura:node:" + nodeID}
}

// NodeIDFromCertificate returns the node ID bound by NodeIdentityURI. The
// certificate must name exactly one identity. The caller verifies the chain.
func NodeIDFromCertificate(certificate *x509.Certificate) (string, bool) {
	if len(certificate.URIs) != 1 {
		return "", false
	}
	id, ok := strings.CutPrefix(certificate.URIs[0].String(), NodeIdentityURI("").String())
	return id, ok && id != ""
}

// NodeCertificateIssuer signs client certificates with an explicitly configured CA.
type NodeCertificateIssuer struct {
	ca    *x509.Certificate
	roots *x509.CertPool
	key   crypto.Signer
}

// LoadNodeCertificateIssuer reads a matching certificate and signing key.
func LoadNodeCertificateIssuer(certPath, keyPath string) (*NodeCertificateIssuer, error) {
	pair, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return nil, fmt.Errorf("load node CA: %w", err)
	}
	ca, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		return nil, fmt.Errorf("parse node CA: %w", err)
	}
	if !ca.BasicConstraintsValid || !ca.IsCA || ca.KeyUsage&x509.KeyUsageCertSign == 0 {
		return nil, errors.New("node CA certificate must allow certificate signing")
	}
	key, ok := pair.PrivateKey.(crypto.Signer)
	if !ok {
		return nil, errors.New("node CA requires a signing key")
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	return &NodeCertificateIssuer{ca: ca, roots: roots, key: key}, nil
}

// ClientCAs returns the trust anchors for certificates this issuer signs.
func (i *NodeCertificateIssuer) ClientCAs() *x509.CertPool {
	return i.roots.Clone()
}

// Issue signs a leaf for the server-assigned node ID and its verified key.
func (i *NodeCertificateIssuer) Issue(nodeID string, key crypto.PublicKey) ([]byte, error) {
	now := time.Now().UTC().Truncate(time.Second)
	if now.Before(i.ca.NotBefore) || !now.Before(i.ca.NotAfter) {
		return nil, errors.New("node CA certificate is outside its validity period")
	}
	notAfter := now.Add(nodeCertificateLifetime)
	if i.ca.NotAfter.Before(notAfter) {
		notAfter = i.ca.NotAfter
	}
	leaf := &x509.Certificate{
		NotBefore:             now,
		NotAfter:              notAfter,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		URIs:                  []*url.URL{NodeIdentityURI(nodeID)},
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, i.ca, key, i.key)
	if err != nil {
		return nil, err
	}
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, err
	}
	// Check inherited CA constraints before enrollment commits the certificate.
	if _, err := certificate.Verify(x509.VerifyOptions{
		Roots: i.roots, CurrentTime: now, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}); err != nil {
		return nil, fmt.Errorf("verify issued node client certificate: %w", err)
	}
	return der, nil
}
