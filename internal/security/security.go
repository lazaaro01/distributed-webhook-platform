package security

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
)

func Token() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}
func Hash(s string) []byte { h := sha256.Sum256([]byte(s)); return h[:] }

type Vault struct{ aead cipher.AEAD }

func NewVault(key []byte) (*Vault, error) {
	b, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	a, err := cipher.NewGCM(b)
	if err != nil {
		return nil, err
	}
	return &Vault{a}, nil
}
func (v *Vault) Encrypt(secret, org string) ([]byte, error) {
	n := make([]byte, v.aead.NonceSize())
	if _, err := rand.Read(n); err != nil {
		return nil, err
	}
	return v.aead.Seal(n, n, []byte(secret), []byte(org)), nil
}
func (v *Vault) Decrypt(data []byte, org string) (string, error) {
	n := v.aead.NonceSize()
	if len(data) < n {
		return "", errors.New("invalid ciphertext")
	}
	b, err := v.aead.Open(nil, data[:n], data[n:], []byte(org))
	return string(b), err
}

type Resolver interface {
	LookupNetIP(context.Context, string, string) ([]netip.Addr, error)
}

var ErrDestinationRejected = errors.New("destination rejected")
var ErrDNSResolution = errors.New("endpoint DNS resolution failed")

func rejected(message string) error { return fmt.Errorf("%w: %s", ErrDestinationRejected, message) }

type URLValidator struct {
	Resolver   Resolver
	Production bool
}

var forbidden = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"), netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"), netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"), netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("2001:db8::/32"), netip.MustParsePrefix("2001::/32"), netip.MustParsePrefix("2002::/16"), netip.MustParsePrefix("64:ff9b::/96"), netip.MustParsePrefix("64:ff9b:1::/48"),
}

func PublicIP(ip netip.Addr) bool {
	ip = ip.Unmap()
	if ip.Is6() && (!netip.MustParsePrefix("2000::/3").Contains(ip) || netip.MustParsePrefix("2001::/23").Contains(ip)) {
		return false
	}
	if !ip.IsValid() || !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.IsLoopback() || ip.IsLinkLocalUnicast() {
		return false
	}
	for _, p := range forbidden {
		if p.Contains(ip) {
			return false
		}
	}
	return true
}
func (v URLValidator) Validate(ctx context.Context, raw string) error {
	_, err := v.Resolve(ctx, raw)
	return err
}

// Resolve validates every DNS answer. Callers must dial the returned literal IP.
func (v URLValidator) Resolve(ctx context.Context, raw string) ([]netip.Addr, error) {
	u, err := url.Parse(raw)
	if err != nil || len(raw) > 2048 || u.Hostname() == "" || u.User != nil || u.Fragment != "" || (u.Scheme != "http" && u.Scheme != "https") || (v.Production && u.Scheme != "https") {
		return nil, rejected("invalid endpoint URL or scheme")
	}
	if strings.Contains(u.Hostname(), "%") {
		return nil, rejected("IP zones forbidden")
	}
	if p := u.Port(); p != "" {
		n, err := strconv.Atoi(p)
		if err != nil || n < 1 || n > 65535 {
			return nil, rejected("invalid endpoint port")
		}
	}
	var ips []netip.Addr
	if ip, err := netip.ParseAddr(u.Hostname()); err == nil {
		ips = []netip.Addr{ip}
	} else {
		r := v.Resolver
		if r == nil {
			r = net.DefaultResolver
		}
		ips, err = r.LookupNetIP(ctx, "ip", u.Hostname())
		if err != nil {
			return nil, ErrDNSResolution
		}
	}
	if len(ips) == 0 {
		return nil, ErrDNSResolution
	}
	for _, ip := range ips {
		if !PublicIP(ip) {
			return nil, rejected("endpoint resolves to forbidden address")
		}
	}
	return ips, nil
}
