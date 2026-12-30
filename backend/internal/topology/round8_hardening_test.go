package topology

import (
	"testing"
	"time"
)

func TestRound8_PreserveBastionSecretsBlocksHostKeyOverride(t *testing.T) {
	prev := BastionConfig{
		Enabled:       true,
		Host:          "10.0.0.10",
		Port:          22,
		Username:      "jump",
		Password:      "s3cr3t",
		PrivateKeyPEM: "PEM-DATA",
	}

	// Confused-deputy attack: prev has NO HostKeyFingerprint, caller injects a new fingerprint to steal secrets.
	dstInjectedFP := BastionConfig{
		Enabled:            true,
		Host:               "10.0.0.10",
		Port:               22,
		Username:           "jump",
		HostKeyFingerprint: "SHA256:attacker-key",
	}
	PreserveBastionSecretsIfSameTarget(&dstInjectedFP, &prev)
	if dstInjectedFP.Password != "" || dstInjectedFP.PrivateKeyPEM != "" {
		t.Fatalf("must NOT preserve secrets when caller injects HostKeyFingerprint not present in prev")
	}

	// Mismatched KnownHostsPath must also refuse to preserve secrets.
	prevWithKH := prev
	prevWithKH.KnownHostsPath = "/etc/treesync/known_hosts"
	dstDiffKH := BastionConfig{
		Enabled:        true,
		Host:           "10.0.0.10",
		Port:           22,
		Username:       "jump",
		KnownHostsPath: "/tmp/other_known_hosts",
	}
	PreserveBastionSecretsIfSameTarget(&dstDiffKH, &prevWithKH)
	if dstDiffKH.Password != "" || dstDiffKH.PrivateKeyPEM != "" {
		t.Fatalf("must NOT preserve secrets when KnownHostsPath changed")
	}

	// Exact same target & host-key verification preserves secrets cleanly.
	dstSame := BastionConfig{
		Enabled:        true,
		Host:           "10.0.0.10",
		Port:           22,
		Username:       "jump",
		KnownHostsPath: "/etc/treesync/known_hosts",
	}
	PreserveBastionSecretsIfSameTarget(&dstSame, &prevWithKH)
	if dstSame.Password != "s3cr3t" || dstSame.PrivateKeyPEM != "PEM-DATA" {
		t.Fatalf("expected secrets preserved when target & host verification match, got %+v", dstSame)
	}
}

func TestRound8_CronHalfHourOffsetDSTZones(t *testing.T) {
	// Test half-hour and 45-minute offset zones (e.g. UTC-03:30, UTC+10:30, UTC+12:45) using FixedZone & IANA if present.
	sched, err := ParseCronExpr("30 3 * * *")
	if err != nil {
		t.Fatalf("ParseCronExpr: %v", err)
	}
	for _, tc := range []struct {
		name string
		loc  *time.Location
	}{
		{"UTC-03:30", time.FixedZone("NST", -3*3600-30*60)},
		{"UTC+10:30", time.FixedZone("LHST", 10*3600+30*60)},
		{"UTC+12:45", time.FixedZone("CHAST", 12*3600+45*60)},
	} {
		// Start at 01:15 local time; Next() must hit 03:30 SAME day (not skip past 03:30!).
		after := time.Date(2026, 3, 8, 1, 15, 0, 0, tc.loc)
		got := sched.Next(after)
		want := time.Date(2026, 3, 8, 3, 30, 0, 0, tc.loc)
		if !got.Equal(want) {
			t.Fatalf("[%s] Next(%v) = %v, want %v", tc.name, after, got, want)
		}
	}

	// Also verify real IANA DST spring-forward if tzdata is present in container/OS.
	if loc, err := time.LoadLocation("America/St_Johns"); err == nil {
		// 2026-03-08 02:00 jumps to 03:00 in America/St_Johns (UTC-03:30 -> UTC-02:30).
		after := time.Date(2026, 3, 8, 1, 15, 0, 0, loc)
		got := sched.Next(after)
		want := time.Date(2026, 3, 8, 3, 30, 0, 0, loc)
		if !got.Equal(want) {
			t.Fatalf("[America/St_Johns DST] Next(%v) = %v, want %v", after, got, want)
		}
	}
}
