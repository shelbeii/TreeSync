package console

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRound10_ValidateEndpointURLPromEscapeAndIPv6Mask(t *testing.T) {
	// 1. validateEndpointURL must reject trailing ?/# SSRF tricks, empty hostname, and invalid ports.
	badEndpoints := []string{
		"http://169.254.169.254#",
		"http://internal:8080?",
		"http://:27310",
		"http://host:99999",
		"http://host:0",
		"http://host/admin",
		"http://user:pass@host:8080",
	}
	for _, ep := range badEndpoints {
		if err := validateEndpointURL(ep); err == nil {
			t.Fatalf("expected validateEndpointURL to reject %q", ep)
		}
	}
	for _, good := range []string{"", "http://10.0.0.1:27310", "https://node.example.com", "http://[::1]:27310/"} {
		if err := validateEndpointURL(good); err != nil {
			t.Fatalf("expected validateEndpointURL to accept %q, got %v", good, err)
		}
	}

	// 2. promLabelEscape must NOT emit illegal \r escape sequences in Prometheus 0.0.4 text format.
	escaped := promLabelEscape("role\r\n\"x\"\\y")
	if strings.Contains(escaped, `\r`) {
		t.Fatalf("promLabelEscape emitted illegal \\r escape: %s", escaped)
	}
	if escaped != `"role \n\"x\"\\y"` {
		t.Fatalf("unexpected promLabelEscape output: %s", escaped)
	}

	// 3. clientIPKey must normalize IPv6 addresses to /64 prefixes so a single /64 cannot flood loginAttempts.
	r1 := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", nil)
	r1.RemoteAddr = "[2001:db8:1:2:aaaa::1]:54321"
	r2 := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", nil)
	r2.RemoteAddr = "[2001:db8:1:2:bbbb::9]:12345"
	k1 := clientIPKey(r1)
	k2 := clientIPKey(r2)
	if k1 != "2001:db8:1:2::/64" || k1 != k2 {
		t.Fatalf("expected IPv6 /64 normalization '2001:db8:1:2::/64', got k1=%q k2=%q", k1, k2)
	}
}
