package model

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
)

// DecodeJSONPreserveNumbers decodes a single JSON value using json.Decoder.UseNumber() so 64-bit BIGINT / Snowflake IDs
// inside dynamic map[string]any payloads are never silently rounded by IEEE-754 float64, rejecting trailing tokens.
func DecodeJSONPreserveNumbers(data []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		if err == nil {
			return errors.New("unexpected trailing JSON data")
		}
		return err
	}
	return nil
}

// DecodeJSONReaderPreserveNumbers decodes a single JSON value from an io.Reader with UseNumber() enabled,
// rejecting unexpected trailing tokens after the root value.
func DecodeJSONReaderPreserveNumbers(r io.Reader, dst any) error {
	dec := json.NewDecoder(r)
	dec.UseNumber()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		if err == nil {
			return errors.New("unexpected trailing JSON data")
		}
		return err
	}
	return nil
}

// NormalizeJSONMap converts json.Number entries in-place into exact int64 (for integers within int64 range),
// exact decimal strings (for integers exceeding int64 or >15-digit high-precision decimals), or float64.
// Skips map hash-writes for unchanged scalar types (strings, bools, nil) which dominate business rows.
func NormalizeJSONMap(m map[string]any) {
	for k, v := range m {
		switch x := v.(type) {
		case json.Number:
			m[k] = normalizeJSONNumber(x)
		case map[string]any:
			NormalizeJSONMap(x)
		case []any:
			normalizeJSONSlice(x)
		}
	}
}

func normalizeJSONSlice(s []any) {
	for i, v := range s {
		switch x := v.(type) {
		case json.Number:
			s[i] = normalizeJSONNumber(x)
		case map[string]any:
			NormalizeJSONMap(x)
		case []any:
			normalizeJSONSlice(x)
		}
	}
}

func normalizeJSONNumber(x json.Number) any {
	raw := x.String()
	if !strings.ContainsAny(raw, ".eE") {
		if i, err := x.Int64(); err == nil {
			return i
		}
		// Preserve integers exceeding int64 range verbatim as string rather than rounding to float64.
		return raw
	}
	// Preserve high-precision decimals (>15 significant mantissa digits) as exact string instead of float64 rounding.
	// Ignore leading zeros and stop before exponent ('e'/'E') so 0.0000000000000012 and 1.2e-15 behave consistently.
	sigDigits := 0
	seenNonZero := false
	for i := 0; i < len(raw); i++ {
		ch := raw[i]
		if ch == 'e' || ch == 'E' {
			break
		}
		if ch >= '0' && ch <= '9' {
			if ch != '0' {
				seenNonZero = true
			}
			if seenNonZero {
				sigDigits++
			}
		}
	}
	if sigDigits > 15 {
		return raw
	}
	if f, err := x.Float64(); err == nil {
		return f
	}
	return raw
}

// NormalizeJSONValue recursively normalizes json.Number values inside arbitrary JSON structures.
func NormalizeJSONValue(v any) any {
	switch x := v.(type) {
	case json.Number:
		return normalizeJSONNumber(x)
	case map[string]any:
		NormalizeJSONMap(x)
		return x
	case []any:
		normalizeJSONSlice(x)
		return x
	default:
		return v
	}
}

func isJSONNull(data []byte) bool {
	return bytes.Equal(bytes.TrimSpace(data), []byte("null"))
}

func (r *RawChange) UnmarshalJSON(data []byte) error {
	if isJSONNull(data) {
		return nil
	}
	type alias RawChange
	var aux alias
	if err := DecodeJSONPreserveNumbers(data, &aux); err != nil {
		return err
	}
	NormalizeJSONMap(aux.BeforeData)
	NormalizeJSONMap(aux.AfterData)
	*r = RawChange(aux)
	return nil
}

func (e *SyncEvent) UnmarshalJSON(data []byte) error {
	if isJSONNull(data) {
		return nil
	}
	type alias SyncEvent
	var aux alias
	if err := DecodeJSONPreserveNumbers(data, &aux); err != nil {
		return err
	}
	NormalizeJSONMap(aux.BeforeData)
	NormalizeJSONMap(aux.AfterData)
	*e = SyncEvent(aux)
	return nil
}

func (c *ConflictRecord) UnmarshalJSON(data []byte) error {
	if isJSONNull(data) {
		return nil
	}
	type alias ConflictRecord
	var aux alias
	if err := DecodeJSONPreserveNumbers(data, &aux); err != nil {
		return err
	}
	NormalizeJSONMap(aux.LocalData)
	NormalizeJSONMap(aux.RemoteData)
	NormalizeJSONMap(aux.MergedData)
	*c = ConflictRecord(aux)
	return nil
}

func (p *SnapshotPage) UnmarshalJSON(data []byte) error {
	if isJSONNull(data) {
		return nil
	}
	type alias SnapshotPage
	var aux alias
	if err := DecodeJSONPreserveNumbers(data, &aux); err != nil {
		return err
	}
	for _, row := range aux.Rows {
		NormalizeJSONMap(row)
	}
	*p = SnapshotPage(aux)
	return nil
}

func (d *AuditRowDiff) UnmarshalJSON(data []byte) error {
	if isJSONNull(data) {
		return nil
	}
	type alias AuditRowDiff
	var aux alias
	if err := DecodeJSONPreserveNumbers(data, &aux); err != nil {
		return err
	}
	NormalizeJSONMap(aux.SourceRow)
	NormalizeJSONMap(aux.TargetRow)
	*d = AuditRowDiff(aux)
	return nil
}
