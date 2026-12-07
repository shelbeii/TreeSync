package storage

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// MySQLFlavor identifies whether a MySQL-protocol server is Oracle/Percona MySQL or MariaDB.
type MySQLFlavor string

const (
	FlavorMySQL   MySQLFlavor = "mysql"
	FlavorMariaDB MySQLFlavor = "mariadb"
)

// MySQLServerInfo captures runtime-detected server capabilities across MySQL 5.6~9.x and MariaDB 10.x/11.x.
type MySQLServerInfo struct {
	RawVersion                     string      `json:"raw_version"`
	Flavor                         MySQLFlavor `json:"flavor"`
	Major                          int         `json:"major"`
	Minor                          int         `json:"minor"`
	Patch                          int         `json:"patch"`
	SupportsJSONObject             bool        `json:"supports_json_object"`               // MySQL >= 5.7.8 or MariaDB >= 10.2.3
	SupportsUpsertRowAlias         bool        `json:"supports_upsert_row_alias"`          // MySQL >= 8.0.20 (NOT MariaDB)
	SupportsLargePrefix            bool        `json:"supports_large_prefix"`              // MySQL >= 5.7.7 or MariaDB >= 10.2.2, or runtime innodb_large_prefix=ON
	UseShowBinaryLogStatus         bool        `json:"use_show_binary_log_status"`         // MySQL >= 8.4.0 (SHOW MASTER STATUS removed)
	SupportsMultiTriggers          bool        `json:"supports_multi_triggers"`            // MySQL >= 5.7.2 or MariaDB >= 10.2.3 (multiple triggers per event/timing)
	SupportsCreateOrReplaceTrigger bool        `json:"supports_create_or_replace_trigger"` // MariaDB >= 10.1.4 (atomic CREATE OR REPLACE TRIGGER)
	AutoIncrementIncrement         int64       `json:"auto_increment_increment"`           // @@auto_increment_increment (default 1)
}

// ColumnInfo holds a table column's name and normalized SQL data type.
type ColumnInfo struct {
	Name     string
	DataType string
}

// IsNumeric reports whether the SQL data type represents a numeric column.
func (c ColumnInfo) IsNumeric() bool {
	switch strings.ToLower(strings.TrimSpace(c.DataType)) {
	case "tinyint", "smallint", "mediumint", "int", "integer", "bigint",
		"decimal", "dec", "numeric", "fixed", "float", "double", "double precision", "real":
		return true
	default:
		return false
	}
}

// DefaultMySQLServerInfo returns modern MySQL 8.0.20+ capabilities (used when generating offline SQL without a live DB).
func DefaultMySQLServerInfo() MySQLServerInfo {
	return MySQLServerInfo{
		RawVersion:                     "8.0.36",
		Flavor:                         FlavorMySQL,
		Major:                          8,
		Minor:                          0,
		Patch:                          36,
		SupportsJSONObject:             true,
		SupportsUpsertRowAlias:         true,
		SupportsLargePrefix:            true,
		UseShowBinaryLogStatus:         false,
		SupportsMultiTriggers:          true,
		SupportsCreateOrReplaceTrigger: false,
		AutoIncrementIncrement:         1,
	}
}

// LegacyMySQL56ServerInfo returns MySQL 5.6 conservative capabilities (useful for offline SQL generation targeting 5.6).
func LegacyMySQL56ServerInfo() MySQLServerInfo {
	return ParseMySQLVersion("5.6.51")
}

var semverRe = regexp.MustCompile(`(\d+)\.(\d+)(?:\.(\d+))?`)

// ParseMySQLVersion parses a MySQL/Percona/MariaDB SELECT VERSION() string into capability flags.
// Examples:
//   - "5.6.51"
//   - "5.7.44-log"
//   - "8.0.36-28" (Percona)
//   - "8.4.3"
//   - "9.1.0"
//   - "10.6.18-MariaDB"
//   - "5.5.5-10.11.8-MariaDB-ubu2204" (MariaDB replication prefix)
//   - "11.4.2-MariaDB"
func ParseMySQLVersion(raw string) MySQLServerInfo {
	trimmed := strings.TrimSpace(raw)
	lower := strings.ToLower(trimmed)

	info := MySQLServerInfo{
		RawVersion: trimmed,
		Flavor:     FlavorMySQL,
	}
	if strings.Contains(lower, "mariadb") {
		info.Flavor = FlavorMariaDB
	}

	versionSrc := trimmed
	// MariaDB often prepends a synthetic "5.5.5-" replication compatibility prefix before its real version.
	if info.Flavor == FlavorMariaDB && strings.HasPrefix(versionSrc, "5.5.5-") {
		versionSrc = strings.TrimPrefix(versionSrc, "5.5.5-")
	}

	if m := semverRe.FindStringSubmatch(versionSrc); len(m) >= 3 {
		info.Major, _ = strconv.Atoi(m[1])
		info.Minor, _ = strconv.Atoi(m[2])
		if len(m) >= 4 && m[3] != "" {
			info.Patch, _ = strconv.Atoi(m[3])
		}
	}

	if info.Flavor == FlavorMariaDB {
		info.SupportsJSONObject = versionAtLeast(info.Major, info.Minor, info.Patch, 10, 2, 3)
		// MariaDB does NOT support MySQL 8.0.20's `INSERT ... VALUES (...) AS alias` syntax; it uses VALUES(col).
		info.SupportsUpsertRowAlias = false
		info.SupportsLargePrefix = versionAtLeast(info.Major, info.Minor, info.Patch, 10, 2, 2)
		info.UseShowBinaryLogStatus = false
		info.SupportsMultiTriggers = versionAtLeast(info.Major, info.Minor, info.Patch, 10, 2, 3)
		info.SupportsCreateOrReplaceTrigger = versionAtLeast(info.Major, info.Minor, info.Patch, 10, 1, 4)
	} else {
		info.SupportsJSONObject = versionAtLeast(info.Major, info.Minor, info.Patch, 5, 7, 8)
		info.SupportsUpsertRowAlias = versionAtLeast(info.Major, info.Minor, info.Patch, 8, 0, 20)
		info.SupportsLargePrefix = versionAtLeast(info.Major, info.Minor, info.Patch, 5, 7, 7)
		info.UseShowBinaryLogStatus = versionAtLeast(info.Major, info.Minor, info.Patch, 8, 4, 0)
		info.SupportsMultiTriggers = versionAtLeast(info.Major, info.Minor, info.Patch, 5, 7, 2)
		info.SupportsCreateOrReplaceTrigger = false
	}
	info.AutoIncrementIncrement = 1

	return info
}

func versionAtLeast(maj, min, patch, wantMaj, wantMin, wantPatch int) bool {
	if maj != wantMaj {
		return maj > wantMaj
	}
	if min != wantMin {
		return min > wantMin
	}
	return patch >= wantPatch
}

// detectMySQLServerInfo queries SELECT VERSION() and (on legacy servers) innodb_large_prefix / innodb_file_format.
func detectMySQLServerInfo(ctx context.Context, db *sql.DB) MySQLServerInfo {
	var raw string
	if err := db.QueryRowContext(ctx, `SELECT VERSION()`).Scan(&raw); err != nil {
		// Fall back to safe 5.7.8+ compatible defaults without 8.0.20 row alias
		return ParseMySQLVersion("5.7.44")
	}
	info := ParseMySQLVersion(raw)

	// On MySQL < 5.7.7 or MariaDB < 10.2.2, probe whether DBA explicitly enabled innodb_large_prefix + Barracuda.
	if !info.SupportsLargePrefix {
		var lp string
		var ff string
		err1 := db.QueryRowContext(ctx, `SELECT @@innodb_large_prefix`).Scan(&lp)
		err2 := db.QueryRowContext(ctx, `SELECT @@innodb_file_format`).Scan(&ff)
		if err1 == nil && err2 == nil {
			lpNorm := strings.ToUpper(strings.TrimSpace(lp))
			ffNorm := strings.ToUpper(strings.TrimSpace(ff))
			if (lpNorm == "1" || lpNorm == "ON") && ffNorm == "BARRACUDA" {
				info.SupportsLargePrefix = true
			}
		}
	}
	var autoIncStep int64
	if err := db.QueryRowContext(ctx, `SELECT @@auto_increment_increment`).Scan(&autoIncStep); err == nil && autoIncStep > 0 {
		info.AutoIncrementIncrement = autoIncStep
	}
	return info
}

// buildMySQLJSONExpr generates the SQL expression inside a trigger to serialize NEW/OLD row columns as JSON.
// - On MySQL >= 5.7.8 and MariaDB >= 10.2.3: uses native JSON_OBJECT(...).
// - On MySQL 5.6 / 5.7.0~5.7.7 / MariaDB < 10.2.3: falls back to safe CONCAT(...) with full JSON string escaping.
func buildMySQLJSONExpr(prefix string, colInfos []ColumnInfo, useNativeJSONObject bool) string {
	columnValue := func(c ColumnInfo) string {
		ref := fmt.Sprintf("%s.`%s`", prefix, c.Name)
		if strings.EqualFold(c.DataType, "timestamp") {
			// UNIX_TIMESTAMP on the native column reads its instant. Format via DATETIME arithmetic
			// so the resulting UTC value does not pass through the current session time zone.
			// Preserve the legacy zero-date sentinel on servers that permit it.
			return fmt.Sprintf("IF(UNIX_TIMESTAMP(%[1]s) = 0, CAST(%[1]s AS CHAR), DATE_FORMAT(TIMESTAMPADD(MICROSECOND, UNIX_TIMESTAMP(%[1]s) * 1000000, '1970-01-01 00:00:00'), '%%Y-%%m-%%dT%%H:%%i:%%s.%%fZ'))", ref)
		}
		return ref
	}
	if useNativeJSONObject {
		parts := make([]string, 0, len(colInfos)*2)
		for _, c := range colInfos {
			parts = append(parts, fmt.Sprintf("'%s', %s", c.Name, columnValue(c)))
		}
		return fmt.Sprintf("JSON_OBJECT(%s)", strings.Join(parts, ", "))
	}

	// Legacy MySQL 5.6 / 5.7.0~5.7.7 / MariaDB < 10.2.3 safe JSON builder via CONCAT & REPLACE.
	// Escapes \, ", CR, LF, TAB and emits unquoted numbers for numeric columns, matching JSON_OBJECT types.
	if len(colInfos) == 0 {
		return "'{}'"
	}
	parts := make([]string, 0, len(colInfos)*3+2)
	parts = append(parts, "'{'")
	for i, c := range colInfos {
		if i > 0 {
			parts = append(parts, "','")
		}
		parts = append(parts, fmt.Sprintf("'\"%s\":'", c.Name))
		ref := columnValue(c)
		if c.IsNumeric() {
			parts = append(parts, fmt.Sprintf("IF(%s IS NULL, 'null', CAST(%s AS CHAR))", ref, ref))
		} else {
			escaped := fmt.Sprintf(
				"REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(CAST(%s AS CHAR), '\\\\', '\\\\\\\\'), '\"', '\\\\\"'), CHAR(13), '\\\\r'), CHAR(10), '\\\\n'), CHAR(9), '\\\\t')",
				ref,
			)
			parts = append(parts, fmt.Sprintf("IF(%s IS NULL, 'null', CONCAT('\"', %s, '\"'))", ref, escaped))
		}
	}
	parts = append(parts, "'}'")
	return fmt.Sprintf("CONCAT(%s)", strings.Join(parts, ", "))
}

// mysqlUpsertSuffix builds the version-aware ON DUPLICATE KEY UPDATE clause:
// - MySQL >= 8.0.20 (incl. 8.4 LTS & 9.x): `AS _ts_new ON DUPLICATE KEY UPDATE col = _ts_new.col` (zero deprecation warnings)
// - MySQL < 8.0.20 & MariaDB (all versions): `ON DUPLICATE KEY UPDATE col = VALUES(col)`
func mysqlUpsertClause(updateCols []string, useRowAlias bool) string {
	updates := make([]string, 0, len(updateCols))
	if useRowAlias {
		for _, c := range updateCols {
			updates = append(updates, fmt.Sprintf("`%s` = `_ts_new`.`%s`", c, c))
		}
		return "AS `_ts_new` ON DUPLICATE KEY UPDATE " + strings.Join(updates, ", ")
	}
	for _, c := range updateCols {
		updates = append(updates, fmt.Sprintf("`%s` = VALUES(`%s`)", c, c))
	}
	return "ON DUPLICATE KEY UPDATE " + strings.Join(updates, ", ")
}
