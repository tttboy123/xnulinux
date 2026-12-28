// SPDX-License-Identifier: GPL-2.0-or-later
package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"
)

// PoolPKI manages the pool's ephemeral (or persisted) ECDSA P-256 CA, server cert,
// and short-lived per-sandbox mTLS leaf certificates (CN=sandbox-<id>).
type PoolPKI struct {
	Dir        string
	CAPath     string
	ServerCert string
	ServerKey  string

	caCert *x509.Certificate
	caKey  *ecdsa.PrivateKey
	caPEM  []byte
}

func NewPoolPKI(dir string, extraIPs ...net.IP) (*PoolPKI, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	serial, err := randSerial()
	if err != nil {
		return nil, err
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: "xm2v-gpu-pool-ca"},
		NotBefore:             time.Now().Add(-5 * time.Minute),
		NotAfter:              time.Now().Add(365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		return nil, err
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		return nil, err
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caPath := filepath.Join(dir, "ca.crt")
	if err := os.WriteFile(caPath, caPEM, 0644); err != nil {
		return nil, err
	}

	pki := &PoolPKI{
		Dir:    dir,
		CAPath: caPath,
		caCert: caCert,
		caKey:  caKey,
		caPEM:  caPEM,
	}
	ips := []net.IP{net.ParseIP("127.0.0.1")}
	for _, ip := range extraIPs {
		if ip != nil && !ip.IsUnspecified() {
			ips = append(ips, ip)
		}
	}
	if addrs, err := net.InterfaceAddrs(); err == nil {
		for _, a := range addrs {
			if ipn, ok := a.(*net.IPNet); ok && ipn.IP != nil && ipn.IP.To4() != nil && !ipn.IP.IsLoopback() {
				ips = append(ips, ipn.IP.To4())
			}
		}
	}
	sCertPEM, sKeyPEM, err := pki.issueLeaf("xm2v-pool-worker", []string{"localhost", "xm2v-pool-worker"}, ips, 30*24*time.Hour)
	if err != nil {
		return nil, err
	}
	pki.ServerCert = filepath.Join(dir, "server.crt")
	pki.ServerKey = filepath.Join(dir, "server.key")
	if err := os.WriteFile(pki.ServerCert, sCertPEM, 0644); err != nil {
		return nil, err
	}
	if err := os.WriteFile(pki.ServerKey, sKeyPEM, 0600); err != nil {
		return nil, err
	}
	return pki, nil
}

func (p *PoolPKI) IssueSandboxCert(sandboxID uint64, ttl time.Duration) (certPEM, keyPEM, caPEM []byte, err error) {
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	cn := fmt.Sprintf("sandbox-%d", sandboxID)
	certPEM, keyPEM, err = p.issueLeaf(cn, []string{cn, "localhost"}, []net.IP{net.ParseIP("127.0.0.1")}, ttl)
	if err != nil {
		return nil, nil, nil, err
	}
	return certPEM, keyPEM, append([]byte(nil), p.caPEM...), nil
}

func (p *PoolPKI) issueLeaf(cn string, dns []string, ips []net.IP, ttl time.Duration) ([]byte, []byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	serial, err := randSerial()
	if err != nil {
		return nil, nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             time.Now().Add(-2 * time.Minute),
		NotAfter:              time.Now().Add(ttl),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		DNSNames:              dns,
		IPAddresses:           ips,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, p.caCert, &key.PublicKey, p.caKey)
	if err != nil {
		return nil, nil, err
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, nil, err
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	return certPEM, keyPEM, nil
}

func randSerial() (*big.Int, error) {
	limit := new(big.Int).Lsh(big.NewInt(1), 128)
	return rand.Int(rand.Reader, limit)
}
