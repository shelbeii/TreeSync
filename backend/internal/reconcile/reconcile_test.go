package reconcile

import "testing"

func TestCanonicalValue_CrossDBDecimalsAndPreservedStrings(t *testing.T) {
	cases := []struct {
		name string
		in   any
		want string
	}{
		{"mysql decimal trailing zero", "100.50", "100.5"},
		{"mysql decimal bytes trailing zeros", []byte("100.00"), "100"},
		{"negative decimal trailing zeros", "-12.3400", "-12.34"},
		{"negative zero decimal", "-0.00", "0"},
		{"zero decimal", "0.000", "0"},
		{"pg float64 whole", float64(100), "100"},
		{"pg float64 frac", float64(100.5), "100.5"},
		{"leading zero integer code preserved", "00123", "00123"},
		{"leading zero dotted code preserved", "001.50", "001.50"},
		{"semver string preserved", "1.2.0", "1.2.0"},
		{"alphanumeric version preserved", "v1.0", "v1.0"},
		{"negative integer preserved", "-42", "-42"},
		{"null value", nil, "<NULL>"},
		{"bool true", true, "1"},
		{"bool false", false, "0"},
	}

	for _, tc := range cases {
		got := CanonicalValue(tc.in)
		if got != tc.want {
			t.Errorf("[%s] CanonicalValue(%#v) = %q, want %q", tc.name, tc.in, got, tc.want)
		}
	}

	// Cross-DB equivalence check: MySQL DECIMAL(12,2) "250.50" MUST equal PG DOUBLE float64(250.5)
	if CanonicalValue([]byte("250.50")) != CanonicalValue(float64(250.5)) {
		t.Fatalf("MySQL DECIMAL(12,2) bytes did not canonicalize identically to PG float64")
	}
	if CanonicalValue("999.00") != CanonicalValue(int64(999)) {
		t.Fatalf("MySQL DECIMAL(12,2) whole number did not canonicalize identically to int64")
	}
}
