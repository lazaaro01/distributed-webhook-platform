package security

import (
	"context"
	"net/netip"
	"testing"
)

type resolver struct{ ips []netip.Addr }

func (r resolver) LookupNetIP(context.Context, string, string) ([]netip.Addr, error) {
	return r.ips, nil
}
func TestVault(t *testing.T) {
	v, err := NewVault(make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	a, err := v.Encrypt("secret", "org-a")
	if err != nil {
		t.Fatal(err)
	}
	b, err := v.Encrypt("secret", "org-a")
	if err != nil {
		t.Fatal(err)
	}
	if string(a) == string(b) {
		t.Fatal("nonce reused")
	}
	s, err := v.Decrypt(a, "org-a")
	if err != nil || s != "secret" {
		t.Fatalf("decrypt %q %v", s, err)
	}
	if _, err = v.Decrypt(a, "org-b"); err == nil {
		t.Fatal("cross tenant decryption")
	}
	a[len(a)-1] ^= 1
	if _, err = v.Decrypt(a, "org-a"); err == nil {
		t.Fatal("tampering accepted")
	}
	if _, err = v.Decrypt([]byte{1}, "org-a"); err == nil {
		t.Fatal("short ciphertext accepted")
	}
}
func TestURLs(t *testing.T) {
	for _, raw := range []string{"http://127.0.0.1", "https://[::1]", "https://10.0.0.1", "http://169.254.169.254/latest", "https://[fc00::1]", "https://[::ffff:127.0.0.1]", "file:///etc/passwd", "https://user:pw@example.com", "https://example.com/#frag", "https://100.100.100.200", "https://[64:ff9b::a00:1]"} {
		t.Run(raw, func(t *testing.T) {
			if (URLValidator{}).Validate(context.Background(), raw) == nil {
				t.Fatal("unsafe URL accepted")
			}
		})
	}
	public := netip.MustParseAddr("8.8.8.8")
	private := netip.MustParseAddr("192.168.1.1")
	v := URLValidator{Resolver: resolver{[]netip.Addr{public}}, Production: true}
	if err := v.Validate(context.Background(), "https://example.com/webhook"); err != nil {
		t.Fatal(err)
	}
	if err := v.Validate(context.Background(), "http://example.com"); err == nil {
		t.Fatal("production HTTP accepted")
	}
	v.Resolver = resolver{[]netip.Addr{public, private}}
	if err := v.Validate(context.Background(), "https://example.com"); err == nil {
		t.Fatal("mixed DNS addresses accepted")
	}
}
func TestToken(t *testing.T) {
	a, err := Token()
	if err != nil {
		t.Fatal(err)
	}
	b, err := Token()
	if err != nil {
		t.Fatal(err)
	}
	if len(a) != 43 || a == b || len(Hash(a)) != 32 {
		t.Fatal("invalid token")
	}
}
