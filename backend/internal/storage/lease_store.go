package storage

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// decodeBinaryWireValue decodes MySQL JSON_OBJECT binary encoding ("base64:type<N>:<b64>"),
// SQLite trigger blob encoding ("hex:sqlite:<hex>"), and PostgreSQL bytea hex encoding ("\x<hex>")
// back into raw bytes. Callers must only invoke this on binary-typed columns (or untyped fallback).
func decodeBinaryWireValue(s string) ([]byte, bool) {
	if strings.HasPrefix(s, "base64:type") {
		rest := s[len("base64:type"):]
		colon := strings.IndexByte(rest, ':')
		if colon > 0 {
			typeNum := rest[:colon]
			allDigits := true
			for i := 0; i < len(typeNum); i++ {
				if typeNum[i] < '0' || typeNum[i] > '9' {
					allDigits = false
					break
				}
			}
			if allDigits {
				if b, err := base64.StdEncoding.DecodeString(rest[colon+1:]); err == nil {
					return b, true
				}
			}
		}
	}
	if strings.HasPrefix(s, "hex:sqlite:") {
		if b, err := hex.DecodeString(s[len("hex:sqlite:"):]); err == nil {
			return b, true
		}
	}
	if len(s) >= 2 && strings.HasPrefix(s, `\x`) && len(s)%2 == 0 {
		if b, err := hex.DecodeString(s[2:]); err == nil {
			return b, true
		}
	}
	return nil, false
}

// LeaseStoreAdapter provides database-atomic Compare-And-Swap leader election backed by the database
// server's own UTC clock (when nowMs <= 0), eliminating host NTP clock-skew split-brain and RMW races
// without requiring any external coordination middleware (etcd/ZooKeeper).
type LeaseStoreAdapter interface {
	TryAcquireOrRenewLeaseAt(ctx context.Context, leaseKey, holderID string, nowMs, ttlMs int64) (acquired bool, fencingTerm int64, err error)
	ReleaseLease(ctx context.Context, leaseKey, holderID string) error
	PingDB(ctx context.Context) error
}

// CoerceMySQLValue safely converts cross-dialect Go values (JSON maps/slices, json.Number)
// into MySQL-driver-compatible SQL parameters without altering arbitrary string values.
// For column-type-aware timestamp/date/boolean conversion, use CoerceMySQLValueForType.
func CoerceMySQLValue(v any) any {
	return CoerceMySQLValueForTypeInLoc(v, "", time.UTC)
}

// CoerceMySQLValueForType converts v according to the target MySQL column SQL data type
// (e.g. "varchar", "text", "datetime", "timestamp", "date", "decimal", "tinyint(1)") using UTC
// for timezone-bearing RFC3339 inputs written to DATETIME/TIMESTAMP columns.
// Text, JSON, and unknown column types strictly preserve strings byte-for-byte.
func CoerceMySQLValueForType(v any, rawDataType string) any {
	return CoerceMySQLValueForTypeInLoc(v, rawDataType, time.UTC)
}

// CoerceMySQLValueForTypeInLoc converts v according to the target MySQL column SQL data type
// and target timezone location (defaults to time.UTC when loc is nil).
func CoerceMySQLValueForTypeInLoc(v any, rawDataType string, loc *time.Location) any {
	if v == nil {
		return nil
	}
	if loc == nil {
		loc = time.UTC
	}
	dt := strings.ToLower(strings.TrimSpace(rawDataType))
	var lt LogicalType
	if dt != "" {
		lt, _, _, _ = ClassifyRawSQLType(dt)
	}

	switch x := v.(type) {
	case map[string]any, []any:
		if b, err := json.Marshal(x); err == nil {
			return string(b)
		}
		return v
	case json.Number:
		switch lt {
		case LogicalDecimal, LogicalFloat, LogicalString, LogicalText, LogicalJSON:
			return x.String()
		default:
			if i, err := x.Int64(); err == nil {
				return i
			}
			return x.String()
		}
	case bool:
		switch lt {
		case LogicalString, LogicalText, LogicalJSON:
			if x {
				return "true"
			}
			return "false"
		case LogicalBool, LogicalInt, LogicalBigInt:
			if x {
				return int64(1)
			}
			return int64(0)
		default:
			return x
		}
	case time.Time:
		switch lt {
		case LogicalDate:
			return x.In(loc).Format("2006-01-02")
		case LogicalDateTime:
			return formatMySQLDateTime(x.In(loc))
		default:
			return x
		}
	case string:
		// Only normalize RFC3339 / ISO-8601 strings when the target MySQL column is explicitly
		// a temporal column (DATETIME / TIMESTAMP / DATE). Text, VARCHAR, JSON, etc. preserve
		// the raw string verbatim so payloads containing ISO timestamps are never corrupted!
		switch lt {
		case LogicalDateTime:
			if normalized, ok := normalizeISO8601ForMySQLInLoc(x, loc); ok {
				return normalized
			}
		case LogicalDate:
			if normalized, ok := normalizeISO8601DateForMySQLInLoc(x, loc); ok {
				return normalized
			}
		case LogicalBool:
			switch strings.ToLower(strings.TrimSpace(x)) {
			case "true", "t", "1":
				return int64(1)
			case "false", "f", "0":
				return int64(0)
			}
		case LogicalBytes:
			if b, ok := decodeBinaryWireValue(x); ok {
				return b
			}
		default:
			if strings.HasPrefix(dt, "bit") {
				if b, ok := decodeBinaryWireValue(x); ok {
					return b
				}
			}
		}
		return x
	default:
		return v
	}
}

// Binding an epoch lets MySQL convert it using the SQL session's time zone.
func mysqlWriteParameter(ctx context.Context, tx *sql.Tx, v any, rawDataType string, loc *time.Location, offsetTimestamp bool) (string, any, error) {
	if strings.EqualFold(strings.TrimSpace(strings.SplitN(rawDataType, "(", 2)[0]), "timestamp") {
		var instant time.Time
		switch value := v.(type) {
		case time.Time:
			instant = value
		case string:
			instant, _ = parseISO8601WithTZ(value)
		}
		if !instant.IsZero() {
			if offsetTimestamp {
				return "?", instant.UTC().Format("2006-01-02 15:04:05.000000") + "+00:00", nil
			}
			const convert = "FROM_UNIXTIME(CAST(? AS DECIMAL(20,6)))"
			epoch := fmt.Sprintf("%d.%06d", instant.Unix(), instant.Nanosecond()/1000)
			// Legacy servers resolve repeated wall times to one instant. Verify the conversion
			// on the same session and reject null/out-of-range results before writing.
			var reversible sql.NullBool
			err := tx.QueryRowContext(ctx, "SELECT UNIX_TIMESTAMP("+convert+") = CAST(? AS DECIMAL(20,6))", epoch, epoch).Scan(&reversible)
			if err != nil {
				return "", nil, err
			}
			if !reversible.Bool || instant.Unix() < 1 {
				return "", nil, fmt.Errorf("TIMESTAMP %s cannot be represented in this MySQL session; use a fixed time_zone within the server TIMESTAMP range", instant.Format(time.RFC3339Nano))
			}
			return convert, epoch, nil
		}
	}
	return "?", CoerceMySQLValueForTypeInLoc(v, rawDataType, loc), nil
}

func formatMySQLDateTime(t time.Time) string {
	if t.Nanosecond()/1000 != 0 {
		return strings.TrimRight(strings.TrimRight(t.Format("2006-01-02 15:04:05.000000"), "0"), ".")
	}
	return t.Format("2006-01-02 15:04:05")
}

// isHighPrecisionJSONDecimal reports whether s has more than 15 significant digits (where IEEE-754 float64
// would silently round/truncate decimal precision or large uint64 integers).
func isHighPrecisionJSONDecimal(s string) bool {
	digits := 0
	started := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == 'e' || c == 'E' {
			break
		}
		if c >= '0' && c <= '9' {
			if c != '0' {
				started = true
			}
			if started {
				digits++
				if digits > 15 {
					return true
				}
			}
		}
	}
	return false
}

// CoerceSQLiteValue safely converts cross-dialect Go values (JSON maps/slices, json.Number)
// into SQLite-driver-compatible SQL parameters.
func CoerceSQLiteValue(v any) any {
	return CoerceSQLiteValueForType(v, "")
}

// CoerceSQLiteValueForType converts v according to the target SQLite column declared type so plain
// TEXT/VARCHAR/JSON columns NEVER misinterpret string literals like "hex:sqlite:..." or "\x..." as BLOBs,
// and high-precision DECIMAL/uint64 json.Numbers preserve exact string precision instead of rounding via float64.
func CoerceSQLiteValueForType(v any, rawDataType string) any {
	if v == nil {
		return nil
	}
	dt := strings.ToLower(strings.TrimSpace(rawDataType))
	var lt LogicalType
	if dt != "" {
		lt, _, _, _ = ClassifyRawSQLType(dt)
	}
	switch x := v.(type) {
	case map[string]any, []any:
		if b, err := json.Marshal(x); err == nil {
			return string(b)
		}
		return v
	case string:
		// Only decode binary wire prefixes when column is explicitly binary OR untyped (dt == "").
		// Note: for untyped columns, skip PG `\x` decoding so untyped text like "\xdead" stays text.
		if lt == LogicalBytes || strings.HasPrefix(dt, "bit") {
			if b, ok := decodeBinaryWireValue(x); ok {
				return b
			}
		} else if dt == "" && (strings.HasPrefix(x, "base64:type") || strings.HasPrefix(x, "hex:sqlite:")) {
			if b, ok := decodeBinaryWireValue(x); ok {
				return b
			}
		}
		return x
	case json.Number:
		if lt == LogicalString || lt == LogicalText || lt == LogicalJSON || lt == LogicalDecimal {
			return x.String()
		}
		if i, err := x.Int64(); err == nil {
			return i
		}
		// Preserve large uint64 (> MaxInt64) and >15-digit decimals losslessly as TEXT rather than rounding via float64.
		s := x.String()
		if isHighPrecisionJSONDecimal(s) {
			return s
		}
		if f, err := x.Float64(); err == nil {
			return f
		}
		return s
	default:
		return v
	}
}

// normalizeISO8601ForMySQL detects RFC3339 / PostgreSQL TIMESTAMPTZ strings (containing 'T' and timezone suffix)
// and converts them into MySQL DATETIME syntax ("YYYY-MM-DD HH:MM:SS[.ffffff]") in UTC.
func normalizeISO8601ForMySQL(s string) (string, bool) {
	return normalizeISO8601ForMySQLInLoc(s, time.UTC)
}

func parseISO8601WithTZ(s string) (time.Time, bool) {
	if len(s) < 20 || len(s) > 40 || s[4] != '-' || s[7] != '-' || (s[10] != 'T' && s[10] != ' ') {
		return time.Time{}, false
	}
	last := s[len(s)-1]
	hasTZ := last == 'Z' || last == 'z' ||
		(len(s) >= 25 && (s[len(s)-6] == '+' || s[len(s)-6] == '-')) ||
		(len(s) >= 22 && (s[len(s)-3] == '+' || s[len(s)-3] == '-'))
	if !hasTZ {
		return time.Time{}, false
	}
	for _, layout := range []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02T15:04:05.999999999-07",
		"2006-01-02T15:04:05-07",
		"2006-01-02 15:04:05.999999999-07:00",
		"2006-01-02 15:04:05-07:00",
		"2006-01-02 15:04:05.999999999-07",
		"2006-01-02 15:04:05-07",
		"2006-01-02 15:04:05.999999999Z",
		"2006-01-02 15:04:05Z",
	} {
		if t, err := time.Parse(layout, s); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

func normalizeISO8601ForMySQLInLoc(s string, loc *time.Location) (string, bool) {
	if loc == nil {
		loc = time.UTC
	}
	if t, ok := parseISO8601WithTZ(s); ok {
		return formatMySQLDateTime(t.In(loc)), true
	}
	// Also normalize timezone-naive ISO-8601 "YYYY-MM-DDTHH:MM:SS[.ffffff]" to MySQL space separator.
	if len(s) >= 19 && len(s) <= 30 && s[4] == '-' && s[7] == '-' && s[10] == 'T' {
		for _, layout := range []string{
			"2006-01-02T15:04:05.999999999",
			"2006-01-02T15:04:05",
		} {
			if t, err := time.ParseInLocation(layout, s, loc); err == nil {
				return formatMySQLDateTime(t), true
			}
		}
	}
	return "", false
}

func normalizeISO8601DateForMySQLInLoc(s string, loc *time.Location) (string, bool) {
	if loc == nil {
		loc = time.UTC
	}
	if t, ok := parseISO8601WithTZ(s); ok {
		return t.In(loc).Format("2006-01-02"), true
	}
	if len(s) >= 19 && s[4] == '-' && s[7] == '-' && (s[10] == 'T' || s[10] == ' ') {
		for _, layout := range []string{
			"2006-01-02T15:04:05.999999999",
			"2006-01-02T15:04:05",
			"2006-01-02 15:04:05.999999999",
			"2006-01-02 15:04:05",
		} {
			if t, err := time.ParseInLocation(layout, s, loc); err == nil {
				return t.Format("2006-01-02"), true
			}
		}
	}
	return "", false
}
