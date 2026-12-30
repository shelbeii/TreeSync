package topology

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestRound3_BastionConfigMarshalJSON_RedactsSecretsAndPaths(t *testing.T) {
	cfg := BastionConfig{
		Enabled:            true,
		Host:               "bastion.internal",
		Port:               2222,
		Username:           "ops",
		Password:           "super-secret-pass",
		PrivateKeyPEM:      "-----BEGIN OPENSSH PRIVATE KEY-----\nSECRET\n-----END OPENSSH PRIVATE KEY-----",
		PrivateKeyPath:     "/etc/treesync/keys/id_ed25519",
		KnownHostsPath:     "/etc/treesync/known_hosts",
		HostKeyFingerprint: "SHA256:abcdef123456",
	}
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("Marshal failed: %v", err)
	}
	s := string(raw)
	for _, forbidden := range []string{"super-secret-pass", "OPENSSH PRIVATE KEY", "/etc/treesync/keys/id_ed25519", "/etc/treesync/known_hosts", "private_key_path", "known_hosts_path"} {
		if strings.Contains(s, forbidden) {
			t.Fatalf("wire JSON leaked sensitive field/path %q: %s", forbidden, s)
		}
	}
	var wire map[string]any
	if err := json.Unmarshal(raw, &wire); err != nil {
		t.Fatalf("Unmarshal failed: %v", err)
	}
	if wire["has_password"] != true || wire["has_private_key"] != true || wire["has_known_hosts"] != true {
		t.Fatalf("expected has_password/has_private_key/has_known_hosts=true, got: %s", s)
	}
}

func TestRound3_PreserveBastionSecretsIfSameTarget_BlocksConfusedDeputySwap(t *testing.T) {
	prev := &BastionConfig{
		Enabled:            true,
		Host:               "bastion.prod.local",
		Port:               22,
		Username:           "syncuser",
		Password:           "prod-secret",
		PrivateKeyPEM:      "PEM-DATA",
		PrivateKeyPath:     "/var/secrets/id_rsa",
		KnownHostsPath:     "/var/secrets/known_hosts",
		HostKeyFingerprint: "SHA256:prod-fp",
	}

	// 1. Identical target (case-insensitive host, default port 0 == 22, omitted fingerprint) MUST preserve secrets
	sameTarget := &BastionConfig{
		Enabled:  true,
		Host:     " BASTION.PROD.LOCAL ",
		Port:     0, // normalizes to 22
		Username: "syncuser",
	}
	PreserveBastionSecretsIfSameTarget(sameTarget, prev)
	if sameTarget.Password != "prod-secret" || sameTarget.PrivateKeyPEM != "PEM-DATA" ||
		sameTarget.PrivateKeyPath != "/var/secrets/id_rsa" || sameTarget.KnownHostsPath != "/var/secrets/known_hosts" {
		t.Fatalf("expected secrets preserved for identical bastion target, got: %+v", sameTarget)
	}

	// 2. Host swap MUST NOT copy credentials (confused-deputy SSH exfiltration defense)
	cases := []struct {
		name string
		dst  BastionConfig
	}{
		{"host_swap", BastionConfig{Enabled: true, Host: "attacker.example.com", Port: 22, Username: "syncuser"}},
		{"port_swap", BastionConfig{Enabled: true, Host: "bastion.prod.local", Port: 2222, Username: "syncuser"}},
		{"user_swap", BastionConfig{Enabled: true, Host: "bastion.prod.local", Port: 22, Username: "root"}},
		{"fingerprint_swap", BastionConfig{Enabled: true, Host: "bastion.prod.local", Port: 22, Username: "syncuser", HostKeyFingerprint: "SHA256:attacker-fp"}},
		{"disabled_dst", BastionConfig{Enabled: false, Host: "bastion.prod.local", Port: 22, Username: "syncuser"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dst := tc.dst
			PreserveBastionSecretsIfSameTarget(&dst, prev)
			if dst.Password != "" || dst.PrivateKeyPEM != "" || dst.PrivateKeyPath != "" || dst.KnownHostsPath != "" {
				t.Fatalf("case %s leaked bastion credentials into swapped target: %+v", tc.name, dst)
			}
		})
	}
}
