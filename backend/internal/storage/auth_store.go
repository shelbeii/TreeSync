package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// UserRole defines Control Plane RBAC roles stored in the sidecar _sync_users table.
type UserRole string

const (
	RoleAdmin    UserRole = "admin"
	RoleOperator UserRole = "operator"
	RoleViewer   UserRole = "viewer"
)

// IsValidRole returns true for supported Control Plane roles.
func IsValidRole(role UserRole) bool {
	switch role {
	case RoleAdmin, RoleOperator, RoleViewer:
		return true
	default:
		return false
	}
}

var (
	ErrUserNotFound       = errors.New("user not found")
	ErrUsernameExists     = errors.New("username already exists")
	ErrLastAdminProtected = errors.New("cannot remove, disable, or demote the last enabled admin user")
	ErrSessionNotFound    = errors.New("session not found or expired")
)

// ConsoleUser represents a Control Plane account stored in sidecar table _sync_users.
type ConsoleUser struct {
	UserID              string   `json:"id"`
	Username            string   `json:"username"`
	DisplayName         string   `json:"display_name"`
	PasswordHash        string   `json:"-"`
	Role                UserRole `json:"role"`
	Enabled             bool     `json:"enabled"`
	MustChangePassword  bool     `json:"must_change_password"`
	FailedLoginAttempts int      `json:"failed_login_attempts"`
	LockedUntilMs       int64    `json:"-"`
	LastLoginAtMs       int64    `json:"-"`
	CreatedAtMs         int64    `json:"-"`
	UpdatedAtMs         int64    `json:"-"`
	CreatedBy           string   `json:"created_by,omitempty"`
}

// ConsoleSession represents a server-persisted Control Plane session in _sync_sessions.
type ConsoleSession struct {
	TokenHash   string
	UserID      string
	CreatedAtMs int64
	ExpiresAtMs int64
	LastSeenMs  int64
	ClientIP    string
	UserAgent   string
}

// UserUpdatePatch specifies mutable fields on ConsoleUser.
type UserUpdatePatch struct {
	DisplayName *string
	Role        *UserRole
	Enabled     *bool
}

// AuthStore manages Control Plane users and persisted sessions inside the sidecar database.
type AuthStore interface {
	EnsureDefaultAdmin(ctx context.Context, username, displayName, passwordHash string, mustChangePassword bool) (created bool, err error)
	CountUsers(ctx context.Context) (int64, error)
	ListUsers(ctx context.Context, query string, role string) ([]ConsoleUser, error)
	GetUserByID(ctx context.Context, userID string) (*ConsoleUser, error)
	GetUserByUsername(ctx context.Context, username string) (*ConsoleUser, error)
	CreateUser(ctx context.Context, user ConsoleUser) (*ConsoleUser, error)
	UpdateUser(ctx context.Context, userID string, patch UserUpdatePatch) (*ConsoleUser, error)
	UpdatePassword(ctx context.Context, userID, passwordHash string, mustChangePassword bool, keepTokenHash string) error
	DeleteUser(ctx context.Context, userID string) error
	RecordLoginFailure(ctx context.Context, userID string, maxAttempts int, lockDuration time.Duration) (attempts int, lockedUntilMs int64, err error)
	RecordLoginSuccess(ctx context.Context, userID string) error
	UnlockUser(ctx context.Context, userID string) (*ConsoleUser, error)

	CreateSession(ctx context.Context, sess ConsoleSession) error
	CreateSessionForVerifiedLogin(ctx context.Context, sess ConsoleSession, expectedPasswordHash string, nowMs int64) error
	ChangePasswordAndRotateSession(ctx context.Context, userID, expectedOldPasswordHash, newPasswordHash string, newSess ConsoleSession, nowMs int64) error
	GetSessionWithUser(ctx context.Context, tokenHash string, nowMs int64) (*ConsoleSession, *ConsoleUser, error)
	TouchSession(ctx context.Context, tokenHash string, nowMs, newExpiresAtMs int64) error
	DeleteSession(ctx context.Context, tokenHash string) error
	DeleteUserSessions(ctx context.Context, userID string) error
	PruneExpiredSessions(ctx context.Context, nowMs int64) (int64, error)
}

type sqlAuthStore struct {
	db            *sql.DB
	usersTable    string
	sessionsTable string
	leaseTable    string
	dialect       string
	mu            *sync.Mutex
}

// NewAuthStore creates a dialect-aware sidecar AuthStore backed by the provided DBAdapter.
func NewAuthStore(db DBAdapter) AuthStore {
	if provider, ok := db.(interface{ AuthStore() AuthStore }); ok {
		return provider.AuthStore()
	}
	switch a := db.(type) {
	case *MySQLAdapter:
		return &sqlAuthStore{
			db:            a.db,
			usersTable:    a.sysTable("_sync_users"),
			sessionsTable: a.sysTable("_sync_sessions"),
			leaseTable:    a.sysTable("_sync_leader_lease"),
			dialect:       "mysql",
		}
	case *PostgresAdapter:
		return &sqlAuthStore{
			db:            a.db,
			usersTable:    a.sysTable("_sync_users"),
			sessionsTable: a.sysTable("_sync_sessions"),
			leaseTable:    a.sysTable("_sync_leader_lease"),
			dialect:       "postgres",
		}
	case *SQLiteAdapter:
		return &sqlAuthStore{
			db:            a.db,
			usersTable:    "_sync_users",
			sessionsTable: "_sync_sessions",
			leaseTable:    "_sync_leader_lease",
			dialect:       "sqlite",
			mu:            &a.mu,
		}
	default:
		return nil
	}
}

func (s *sqlAuthStore) lock() func() {
	if s.mu == nil {
		return func() {}
	}
	s.mu.Lock()
	return s.mu.Unlock
}

func (s *sqlAuthStore) bind(pos int) string {
	if s.dialect == "postgres" {
		return fmt.Sprintf("$%d", pos)
	}
	return "?"
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func isUniqueViolationErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unique constraint failed") ||
		strings.Contains(msg, "duplicate entry") ||
		strings.Contains(msg, "duplicate key value violates unique constraint") ||
		strings.Contains(msg, "sqlstate 23505") ||
		strings.Contains(msg, "error 1062")
}

func scanUserRow(scanner interface{ Scan(...any) error }) (ConsoleUser, error) {
	var (
		u        ConsoleUser
		roleStr  string
		enabled  int
		mustChg  int
	)
	err := scanner.Scan(
		&u.UserID,
		&u.Username,
		&u.DisplayName,
		&u.PasswordHash,
		&roleStr,
		&enabled,
		&mustChg,
		&u.FailedLoginAttempts,
		&u.LockedUntilMs,
		&u.LastLoginAtMs,
		&u.CreatedAtMs,
		&u.UpdatedAtMs,
		&u.CreatedBy,
	)
	if err != nil {
		return ConsoleUser{}, err
	}
	u.Role = UserRole(roleStr)
	u.Enabled = enabled != 0
	u.MustChangePassword = mustChg != 0
	return u, nil
}

const userSelectCols = `user_id, username, display_name, password_hash, role, enabled, must_change_password, failed_login_attempts, locked_until_ms, last_login_at_ms, created_at_ms, updated_at_ms, created_by`

func (s *sqlAuthStore) EnsureDefaultAdmin(ctx context.Context, username, displayName, passwordHash string, mustChangePassword bool) (bool, error) {
	unlock := s.lock()
	defer unlock()

	username = strings.ToLower(strings.TrimSpace(username))
	if username == "" {
		username = "admin"
	}
	if strings.TrimSpace(displayName) == "" {
		displayName = "系统管理员"
	}

	tx, err := beginFencedWrite(ctx, s.db, s.dialect, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	var count int64
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+s.usersTable).Scan(&count); err != nil {
		return false, err
	}
	if count > 0 {
		return false, nil
	}

	nowMs := time.Now().UTC().UnixMilli()
	userID := uuid.NewString()
	insert := fmt.Sprintf(
		"INSERT INTO %s (%s) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
		s.usersTable, userSelectCols,
		s.bind(1), s.bind(2), s.bind(3), s.bind(4), s.bind(5), s.bind(6),
		s.bind(7), s.bind(8), s.bind(9), s.bind(10), s.bind(11), s.bind(12), s.bind(13),
	)
	if _, err := tx.ExecContext(ctx, insert,
		userID, username, displayName, passwordHash, string(RoleAdmin),
		1, boolToInt(mustChangePassword), 0, int64(0), int64(0), nowMs, nowMs, "system",
	); err != nil {
		if isUniqueViolationErr(err) {
			return false, nil
		}
		return false, err
	}
	if err := commitLeaderWrite(ctx, tx, s.leaseTable, s.dialect); err != nil {
		return false, err
	}
	return true, nil
}

func (s *sqlAuthStore) CountUsers(ctx context.Context) (int64, error) {
	unlock := s.lock()
	defer unlock()

	var count int64
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+s.usersTable).Scan(&count); err != nil {
		return 0, err
	}
	return count, nil
}

func (s *sqlAuthStore) ListUsers(ctx context.Context, query string, role string) ([]ConsoleUser, error) {
	unlock := s.lock()
	defer unlock()

	var (
		conds []string
		args  []any
	)
	if q := strings.ToLower(strings.TrimSpace(query)); q != "" {
		var like, esc string
		if s.dialect == "mysql" {
			like = EscapeLikePatternBang(q)
			esc = " ESCAPE '!'"
		} else {
			like = EscapeLikePattern(q)
			esc = ` ESCAPE '\'`
		}
		args = append(args, like, like)
		conds = append(conds, fmt.Sprintf("(LOWER(username) LIKE %s%s OR LOWER(display_name) LIKE %s%s)", s.bind(len(args)-1), esc, s.bind(len(args)), esc))
	}
	if r := strings.ToLower(strings.TrimSpace(role)); r != "" && r != "all" {
		args = append(args, r)
		conds = append(conds, fmt.Sprintf("role = %s", s.bind(len(args))))
	}

	sqlStr := "SELECT " + userSelectCols + " FROM " + s.usersTable
	if len(conds) > 0 {
		sqlStr += " WHERE " + strings.Join(conds, " AND ")
	}
	sqlStr += " ORDER BY created_at_ms ASC, username ASC"

	rows, err := s.db.QueryContext(ctx, sqlStr, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	users := make([]ConsoleUser, 0)
	for rows.Next() {
		u, err := scanUserRow(rows)
		if err != nil {
			return nil, err
		}
		users = append(users, u)
	}
	return users, rows.Err()
}

func (s *sqlAuthStore) GetUserByID(ctx context.Context, userID string) (*ConsoleUser, error) {
	unlock := s.lock()
	defer unlock()

	return s.getUserByIDLocked(ctx, s.db, userID)
}

func (s *sqlAuthStore) getUserByIDLockedForUpdate(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, userID string) (*ConsoleUser, error) {
	suffix := ""
	if s.dialect != "sqlite" {
		suffix = " FOR UPDATE"
	}
	row := q.QueryRowContext(ctx, "SELECT "+userSelectCols+" FROM "+s.usersTable+" WHERE user_id = "+s.bind(1)+suffix, userID)
	u, err := scanUserRow(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrUserNotFound
	}
	if err != nil {
		return nil, err
	}
	return &u, nil
}

func (s *sqlAuthStore) getUserByIDLocked(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, userID string) (*ConsoleUser, error) {
	row := q.QueryRowContext(ctx, "SELECT "+userSelectCols+" FROM "+s.usersTable+" WHERE user_id = "+s.bind(1), userID)
	u, err := scanUserRow(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrUserNotFound
	}
	if err != nil {
		return nil, err
	}
	return &u, nil
}

func (s *sqlAuthStore) GetUserByUsername(ctx context.Context, username string) (*ConsoleUser, error) {
	unlock := s.lock()
	defer unlock()

	norm := strings.ToLower(strings.TrimSpace(username))
	row := s.db.QueryRowContext(ctx, "SELECT "+userSelectCols+" FROM "+s.usersTable+" WHERE username = "+s.bind(1), norm)
	u, err := scanUserRow(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrUserNotFound
	}
	if err != nil {
		return nil, err
	}
	return &u, nil
}

func (s *sqlAuthStore) CreateUser(ctx context.Context, user ConsoleUser) (*ConsoleUser, error) {
	unlock := s.lock()
	defer unlock()

	user.Username = strings.ToLower(strings.TrimSpace(user.Username))
	user.DisplayName = strings.TrimSpace(user.DisplayName)
	if user.UserID == "" {
		user.UserID = uuid.NewString()
	}
	if !IsValidRole(user.Role) {
		user.Role = RoleViewer
	}
	nowMs := time.Now().UTC().UnixMilli()
	if user.CreatedAtMs == 0 {
		user.CreatedAtMs = nowMs
	}
	user.UpdatedAtMs = nowMs

	tx, err := beginFencedWrite(ctx, s.db, s.dialect, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var existing int
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+s.usersTable+" WHERE username = "+s.bind(1), user.Username).Scan(&existing); err != nil {
		return nil, err
	}
	if existing > 0 {
		return nil, ErrUsernameExists
	}

	insert := fmt.Sprintf(
		"INSERT INTO %s (%s) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
		s.usersTable, userSelectCols,
		s.bind(1), s.bind(2), s.bind(3), s.bind(4), s.bind(5), s.bind(6),
		s.bind(7), s.bind(8), s.bind(9), s.bind(10), s.bind(11), s.bind(12), s.bind(13),
	)
	if _, err := tx.ExecContext(ctx, insert,
		user.UserID, user.Username, user.DisplayName, user.PasswordHash, string(user.Role),
		boolToInt(user.Enabled), boolToInt(user.MustChangePassword),
		user.FailedLoginAttempts, user.LockedUntilMs, user.LastLoginAtMs,
		user.CreatedAtMs, user.UpdatedAtMs, user.CreatedBy,
	); err != nil {
		if isUniqueViolationErr(err) {
			return nil, ErrUsernameExists
		}
		return nil, err
	}

	if err := commitLeaderWrite(ctx, tx, s.leaseTable, s.dialect); err != nil {
		return nil, err
	}
	return &user, nil
}

func (s *sqlAuthStore) countOtherEnabledAdminsTx(ctx context.Context, tx *sql.Tx, excludeUserID string) (int64, error) {
	if s.dialect == "sqlite" {
		var cnt int64
		q := fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE role = %s AND enabled = 1 AND user_id <> %s", s.usersTable, s.bind(1), s.bind(2))
		if err := tx.QueryRowContext(ctx, q, string(RoleAdmin), excludeUserID).Scan(&cnt); err != nil {
			return 0, err
		}
		return cnt, nil
	}
	// Lock all enabled admin rows in deterministic order so concurrent demotions/deletions cannot both pass and leave 0 admins.
	q := fmt.Sprintf("SELECT user_id FROM %s WHERE role = %s AND enabled = 1 ORDER BY user_id ASC FOR UPDATE", s.usersTable, s.bind(1))
	rows, err := tx.QueryContext(ctx, q, string(RoleAdmin))
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var cnt int64
	for rows.Next() {
		var uid string
		if err := rows.Scan(&uid); err != nil {
			return 0, err
		}
		if uid != excludeUserID {
			cnt++
		}
	}
	return cnt, rows.Err()
}

func (s *sqlAuthStore) UpdateUser(ctx context.Context, userID string, patch UserUpdatePatch) (*ConsoleUser, error) {
	unlock := s.lock()
	defer unlock()

	var updated *ConsoleUser
	err := RetryTransient(ctx, 3, func() error {
		tx, err := beginFencedWrite(ctx, s.db, s.dialect, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()

		// Lock enabled admin rows in deterministic ORDER BY user_id ASC FIRST when role or enabled may change,
		// eliminating AB-BA deadlocks between concurrent admin demotions/disables!
		var others int64
		needAdminLock := patch.Role != nil || patch.Enabled != nil
		if needAdminLock {
			others, err = s.countOtherEnabledAdminsTx(ctx, tx, userID)
			if err != nil {
				return err
			}
		}

		cur, err := s.getUserByIDLockedForUpdate(ctx, tx, userID)
		if err != nil {
			return err
		}

		nextDisplay := cur.DisplayName
		if patch.DisplayName != nil {
			nextDisplay = strings.TrimSpace(*patch.DisplayName)
		}
		nextRole := cur.Role
		if patch.Role != nil {
			nextRole = *patch.Role
		}
		nextEnabled := cur.Enabled
		if patch.Enabled != nil {
			nextEnabled = *patch.Enabled
		}

		// Enforce last enabled admin invariant atomically inside the write transaction.
		if cur.Role == RoleAdmin && cur.Enabled && (nextRole != RoleAdmin || !nextEnabled) {
			if !needAdminLock {
				others, err = s.countOtherEnabledAdminsTx(ctx, tx, userID)
				if err != nil {
					return err
				}
			}
			if others == 0 {
				return ErrLastAdminProtected
			}
		}

		nowMs := time.Now().UTC().UnixMilli()
		upd := fmt.Sprintf(
			"UPDATE %s SET display_name = %s, role = %s, enabled = %s, updated_at_ms = %s WHERE user_id = %s",
			s.usersTable, s.bind(1), s.bind(2), s.bind(3), s.bind(4), s.bind(5),
		)
		if _, err := tx.ExecContext(ctx, upd, nextDisplay, string(nextRole), boolToInt(nextEnabled), nowMs, userID); err != nil {
			return err
		}

		// Revoke all sessions immediately if user is disabled or role changed.
		if !nextEnabled || nextRole != cur.Role {
			if _, err := tx.ExecContext(ctx, "DELETE FROM "+s.sessionsTable+" WHERE user_id = "+s.bind(1), userID); err != nil {
				return err
			}
		}

		if err := commitLeaderWrite(ctx, tx, s.leaseTable, s.dialect); err != nil {
			return err
		}

		cur.DisplayName = nextDisplay
		cur.Role = nextRole
		cur.Enabled = nextEnabled
		cur.UpdatedAtMs = nowMs
		updated = cur
		return nil
	})
	if err != nil {
		return nil, err
	}
	return updated, nil
}

func (s *sqlAuthStore) UpdatePassword(ctx context.Context, userID, passwordHash string, mustChangePassword bool, keepTokenHash string) error {
	unlock := s.lock()
	defer unlock()

	tx, err := beginFencedWrite(ctx, s.db, s.dialect, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := s.getUserByIDLockedForUpdate(ctx, tx, userID); err != nil {
		return err
	}

	nowMs := time.Now().UTC().UnixMilli()
	upd := fmt.Sprintf(
		"UPDATE %s SET password_hash = %s, must_change_password = %s, failed_login_attempts = 0, locked_until_ms = 0, updated_at_ms = %s WHERE user_id = %s",
		s.usersTable, s.bind(1), s.bind(2), s.bind(3), s.bind(4),
	)
	if _, err := tx.ExecContext(ctx, upd, passwordHash, boolToInt(mustChangePassword), nowMs, userID); err != nil {
		return err
	}

	if keepTokenHash != "" {
		del := fmt.Sprintf("DELETE FROM %s WHERE user_id = %s AND token_hash <> %s", s.sessionsTable, s.bind(1), s.bind(2))
		if _, err := tx.ExecContext(ctx, del, userID, keepTokenHash); err != nil {
			return err
		}
	} else {
		if _, err := tx.ExecContext(ctx, "DELETE FROM "+s.sessionsTable+" WHERE user_id = "+s.bind(1), userID); err != nil {
			return err
		}
	}

	return commitLeaderWrite(ctx, tx, s.leaseTable, s.dialect)
}

func (s *sqlAuthStore) DeleteUser(ctx context.Context, userID string) error {
	unlock := s.lock()
	defer unlock()

	return RetryTransient(ctx, 3, func() error {
		tx, err := beginFencedWrite(ctx, s.db, s.dialect, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()

		// Lock enabled admin rows in deterministic ORDER BY user_id ASC FIRST to eliminate AB-BA deadlocks!
		others, err := s.countOtherEnabledAdminsTx(ctx, tx, userID)
		if err != nil {
			return err
		}
		cur, err := s.getUserByIDLockedForUpdate(ctx, tx, userID)
		if err != nil {
			return err
		}
		if cur.Role == RoleAdmin && cur.Enabled && others == 0 {
			return ErrLastAdminProtected
		}

		if _, err := tx.ExecContext(ctx, "DELETE FROM "+s.sessionsTable+" WHERE user_id = "+s.bind(1), userID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "DELETE FROM "+s.usersTable+" WHERE user_id = "+s.bind(1), userID); err != nil {
			return err
		}

		return commitLeaderWrite(ctx, tx, s.leaseTable, s.dialect)
	})
}

func (s *sqlAuthStore) RecordLoginFailure(ctx context.Context, userID string, maxAttempts int, lockDuration time.Duration) (int, int64, error) {
	unlock := s.lock()
	defer unlock()

	tx, err := beginFencedWrite(ctx, s.db, s.dialect, nil)
	if err != nil {
		return 0, 0, err
	}
	defer tx.Rollback()

	cur, err := s.getUserByIDLockedForUpdate(ctx, tx, userID)
	if err != nil {
		return 0, 0, err
	}

	nowMs := time.Now().UTC().UnixMilli()
	attempts := cur.FailedLoginAttempts + 1
	if cur.LockedUntilMs > 0 && cur.LockedUntilMs <= nowMs {
		// Previous lockout already expired; start a fresh window.
		attempts = 1
	}
	var lockedUntilMs int64
	if maxAttempts > 0 && attempts >= maxAttempts {
		lockedUntilMs = nowMs + lockDuration.Milliseconds()
	}

	upd := fmt.Sprintf(
		"UPDATE %s SET failed_login_attempts = %s, locked_until_ms = %s, updated_at_ms = %s WHERE user_id = %s",
		s.usersTable, s.bind(1), s.bind(2), s.bind(3), s.bind(4),
	)
	if _, err := tx.ExecContext(ctx, upd, attempts, lockedUntilMs, nowMs, userID); err != nil {
		return 0, 0, err
	}
	if err := commitLeaderWrite(ctx, tx, s.leaseTable, s.dialect); err != nil {
		return 0, 0, err
	}
	return attempts, lockedUntilMs, nil
}

func (s *sqlAuthStore) RecordLoginSuccess(ctx context.Context, userID string) error {
	unlock := s.lock()
	defer unlock()

	nowMs := time.Now().UTC().UnixMilli()
	upd := fmt.Sprintf(
		"UPDATE %s SET failed_login_attempts = 0, locked_until_ms = 0, last_login_at_ms = %s, updated_at_ms = %s WHERE user_id = %s",
		s.usersTable, s.bind(1), s.bind(2), s.bind(3),
	)
	_, err := execLeaderWrite(ctx, s.db, s.leaseTable, s.dialect, upd, nowMs, nowMs, userID)
	return err
}

func (s *sqlAuthStore) UnlockUser(ctx context.Context, userID string) (*ConsoleUser, error) {
	unlock := s.lock()
	defer unlock()

	tx, err := beginFencedWrite(ctx, s.db, s.dialect, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	cur, err := s.getUserByIDLockedForUpdate(ctx, tx, userID)
	if err != nil {
		return nil, err
	}
	nowMs := time.Now().UTC().UnixMilli()
	upd := fmt.Sprintf(
		"UPDATE %s SET failed_login_attempts = 0, locked_until_ms = 0, updated_at_ms = %s WHERE user_id = %s",
		s.usersTable, s.bind(1), s.bind(2),
	)
	if _, err := tx.ExecContext(ctx, upd, nowMs, userID); err != nil {
		return nil, err
	}
	if err := commitLeaderWrite(ctx, tx, s.leaseTable, s.dialect); err != nil {
		return nil, err
	}
	cur.FailedLoginAttempts = 0
	cur.LockedUntilMs = 0
	cur.UpdatedAtMs = nowMs
	return cur, nil
}

func (s *sqlAuthStore) CreateSession(ctx context.Context, sess ConsoleSession) error {
	unlock := s.lock()
	defer unlock()

	insert := fmt.Sprintf(
		"INSERT INTO %s (token_hash, user_id, created_at_ms, expires_at_ms, last_seen_at_ms, client_ip, user_agent) VALUES (%s,%s,%s,%s,%s,%s,%s)",
		s.sessionsTable,
		s.bind(1), s.bind(2), s.bind(3), s.bind(4), s.bind(5), s.bind(6), s.bind(7),
	)
	_, err := execLeaderWrite(ctx, s.db, s.leaseTable, s.dialect, insert,
		sess.TokenHash, sess.UserID, sess.CreatedAtMs, sess.ExpiresAtMs, sess.LastSeenMs, sess.ClientIP, sess.UserAgent,
	)
	return err
}

// CreateSessionForVerifiedLogin atomically re-verifies inside a DB transaction that the user is still
// enabled, unlocked, and has the exact same password_hash before inserting the new session and clearing
// failed login counters — preventing post-password-reset stale-password session issuance races!
func (s *sqlAuthStore) CreateSessionForVerifiedLogin(ctx context.Context, sess ConsoleSession, expectedPasswordHash string, nowMs int64) error {
	unlock := s.lock()
	defer unlock()

	tx, err := beginFencedWrite(ctx, s.db, s.dialect, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	cur, err := s.getUserByIDLockedForUpdate(ctx, tx, sess.UserID)
	if err != nil {
		return err
	}
	if !cur.Enabled || cur.PasswordHash != expectedPasswordHash || cur.LockedUntilMs > nowMs {
		return ErrSessionNotFound
	}
	insert := fmt.Sprintf(
		"INSERT INTO %s (token_hash, user_id, created_at_ms, expires_at_ms, last_seen_at_ms, client_ip, user_agent) VALUES (%s,%s,%s,%s,%s,%s,%s)",
		s.sessionsTable,
		s.bind(1), s.bind(2), s.bind(3), s.bind(4), s.bind(5), s.bind(6), s.bind(7),
	)
	if _, err := tx.ExecContext(ctx, insert,
		sess.TokenHash, sess.UserID, sess.CreatedAtMs, sess.ExpiresAtMs, sess.LastSeenMs, sess.ClientIP, sess.UserAgent,
	); err != nil {
		return err
	}
	upd := fmt.Sprintf(
		"UPDATE %s SET failed_login_attempts = 0, locked_until_ms = 0, last_login_at_ms = %s, updated_at_ms = %s WHERE user_id = %s",
		s.usersTable, s.bind(1), s.bind(2), s.bind(3),
	)
	if _, err := tx.ExecContext(ctx, upd, nowMs, nowMs, sess.UserID); err != nil {
		return err
	}
	return commitLeaderWrite(ctx, tx, s.leaseTable, s.dialect)
}

// ChangePasswordAndRotateSession atomically locks the user row, verifies the account is enabled,
// unlocked, and still holds expectedOldPasswordHash (defeating TOCTOU races against concurrent
// admin password resets or role demotions), updates the password, revokes all prior sessions,
// and inserts the rotated session in one leader-fenced transaction.
func (s *sqlAuthStore) ChangePasswordAndRotateSession(ctx context.Context, userID, expectedOldPasswordHash, newPasswordHash string, newSess ConsoleSession, nowMs int64) error {
	unlock := s.lock()
	defer unlock()

	return RetryTransient(ctx, 3, func() error {
		tx, err := beginFencedWrite(ctx, s.db, s.dialect, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()

		cur, err := s.getUserByIDLockedForUpdate(ctx, tx, userID)
		if err != nil {
			return err
		}
		if !cur.Enabled || cur.PasswordHash != expectedOldPasswordHash || cur.LockedUntilMs > nowMs {
			return ErrSessionNotFound
		}
		upd := fmt.Sprintf(
			"UPDATE %s SET password_hash = %s, must_change_password = 0, failed_login_attempts = 0, locked_until_ms = 0, updated_at_ms = %s WHERE user_id = %s",
			s.usersTable, s.bind(1), s.bind(2), s.bind(3),
		)
		if _, err := tx.ExecContext(ctx, upd, newPasswordHash, nowMs, userID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "DELETE FROM "+s.sessionsTable+" WHERE user_id = "+s.bind(1), userID); err != nil {
			return err
		}
		insert := fmt.Sprintf(
			"INSERT INTO %s (token_hash, user_id, created_at_ms, expires_at_ms, last_seen_at_ms, client_ip, user_agent) VALUES (%s,%s,%s,%s,%s,%s,%s)",
			s.sessionsTable,
			s.bind(1), s.bind(2), s.bind(3), s.bind(4), s.bind(5), s.bind(6), s.bind(7),
		)
		if _, err := tx.ExecContext(ctx, insert,
			newSess.TokenHash, newSess.UserID, newSess.CreatedAtMs, newSess.ExpiresAtMs, newSess.LastSeenMs, newSess.ClientIP, newSess.UserAgent,
		); err != nil {
			return err
		}
		return commitLeaderWrite(ctx, tx, s.leaseTable, s.dialect)
	})
}

func (s *sqlAuthStore) GetSessionWithUser(ctx context.Context, tokenHash string, nowMs int64) (*ConsoleSession, *ConsoleUser, error) {
	unlock := s.lock()
	defer unlock()

	query := fmt.Sprintf(`
		SELECT
			sess.token_hash, sess.user_id, sess.created_at_ms, sess.expires_at_ms, sess.last_seen_at_ms, sess.client_ip, sess.user_agent,
			u.user_id, u.username, u.display_name, u.password_hash, u.role, u.enabled, u.must_change_password,
			u.failed_login_attempts, u.locked_until_ms, u.last_login_at_ms, u.created_at_ms, u.updated_at_ms, u.created_by
		FROM %s sess
		INNER JOIN %s u ON u.user_id = sess.user_id
		WHERE sess.token_hash = %s AND sess.expires_at_ms > %s`,
		s.sessionsTable, s.usersTable, s.bind(1), s.bind(2),
	)

	var (
		sess    ConsoleSession
		u       ConsoleUser
		roleStr string
		enabled int
		mustChg int
	)
	err := s.db.QueryRowContext(ctx, query, tokenHash, nowMs).Scan(
		&sess.TokenHash, &sess.UserID, &sess.CreatedAtMs, &sess.ExpiresAtMs, &sess.LastSeenMs, &sess.ClientIP, &sess.UserAgent,
		&u.UserID, &u.Username, &u.DisplayName, &u.PasswordHash, &roleStr, &enabled, &mustChg,
		&u.FailedLoginAttempts, &u.LockedUntilMs, &u.LastLoginAtMs, &u.CreatedAtMs, &u.UpdatedAtMs, &u.CreatedBy,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, ErrSessionNotFound
	}
	if err != nil {
		return nil, nil, err
	}
	u.Role = UserRole(roleStr)
	u.Enabled = enabled != 0
	u.MustChangePassword = mustChg != 0
	return &sess, &u, nil
}

func (s *sqlAuthStore) TouchSession(ctx context.Context, tokenHash string, nowMs, newExpiresAtMs int64) error {
	unlock := s.lock()
	defer unlock()

	upd := fmt.Sprintf(
		"UPDATE %s SET last_seen_at_ms = %s, expires_at_ms = %s WHERE token_hash = %s",
		s.sessionsTable, s.bind(1), s.bind(2), s.bind(3),
	)
	_, err := execLeaderWrite(ctx, s.db, s.leaseTable, s.dialect, upd, nowMs, newExpiresAtMs, tokenHash)
	return err
}

func (s *sqlAuthStore) DeleteSession(ctx context.Context, tokenHash string) error {
	unlock := s.lock()
	defer unlock()

	_, err := execLeaderWrite(ctx, s.db, s.leaseTable, s.dialect,
		"DELETE FROM "+s.sessionsTable+" WHERE token_hash = "+s.bind(1), tokenHash)
	return err
}

func (s *sqlAuthStore) DeleteUserSessions(ctx context.Context, userID string) error {
	unlock := s.lock()
	defer unlock()

	_, err := execLeaderWrite(ctx, s.db, s.leaseTable, s.dialect,
		"DELETE FROM "+s.sessionsTable+" WHERE user_id = "+s.bind(1), userID)
	return err
}

func (s *sqlAuthStore) PruneExpiredSessions(ctx context.Context, nowMs int64) (int64, error) {
	const chunkSize = 1000
	var total int64
	for {
		if ctx.Err() != nil {
			return total, ctx.Err()
		}
		unlock := s.lock()
		var (
			res sql.Result
			err error
		)
		switch s.dialect {
		case "mysql":
			res, err = execLeaderWrite(ctx, s.db, s.leaseTable, s.dialect,
				fmt.Sprintf("DELETE FROM %s WHERE expires_at_ms <= ? LIMIT %d", s.sessionsTable, chunkSize), nowMs)
		case "postgres":
			res, err = execLeaderWrite(ctx, s.db, s.leaseTable, s.dialect,
				fmt.Sprintf("DELETE FROM %s WHERE ctid IN (SELECT ctid FROM %s WHERE expires_at_ms <= $1 LIMIT %d)", s.sessionsTable, s.sessionsTable, chunkSize), nowMs)
		default:
			res, err = execLeaderWrite(ctx, s.db, s.leaseTable, s.dialect,
				fmt.Sprintf("DELETE FROM %s WHERE rowid IN (SELECT rowid FROM %s WHERE expires_at_ms <= ? LIMIT %d)", s.sessionsTable, s.sessionsTable, chunkSize), nowMs)
		}
		unlock()
		if err != nil {
			return total, err
		}
		n, _ := res.RowsAffected()
		total += n
		if n < chunkSize {
			break
		}
	}
	return total, nil
}
