package storage

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestAuthStoreLifecycleAndInvariants(t *testing.T) {
	ctx := context.Background()
	db, err := NewSQLiteAdapter(filepath.Join(t.TempDir(), "auth.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}

	// _sync_users and _sync_sessions must never appear in business table discovery.
	tables, err := db.ListTables(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, tbl := range tables {
		if strings.HasPrefix(tbl, "_sync_") {
			t.Fatalf("sidecar table %q leaked into ListTables()", tbl)
		}
	}

	store := NewAuthStore(db)
	if store == nil {
		t.Fatal("NewAuthStore returned nil for SQLiteAdapter")
	}

	// 1. Seed default admin once (idempotent on second call)
	created, err := store.EnsureDefaultAdmin(ctx, "admin", "系统管理员", "hash-1", true)
	if err != nil || !created {
		t.Fatalf("expected first EnsureDefaultAdmin created=true, got created=%v err=%v", created, err)
	}
	created2, err := store.EnsureDefaultAdmin(ctx, "admin", "系统管理员", "hash-2", false)
	if err != nil || created2 {
		t.Fatalf("expected second EnsureDefaultAdmin created=false, got created=%v err=%v", created2, err)
	}
	admin, err := store.GetUserByUsername(ctx, "ADMIN")
	if err != nil {
		t.Fatal(err)
	}
	if admin.PasswordHash != "hash-1" || !admin.MustChangePassword || admin.Role != RoleAdmin || !admin.Enabled {
		t.Fatalf("unexpected seeded admin: %+v", admin)
	}

	// 2. Last enabled admin cannot be disabled, demoted, or deleted
	f := false
	opRole := RoleOperator
	if _, err := store.UpdateUser(ctx, admin.UserID, UserUpdatePatch{Enabled: &f}); !errors.Is(err, ErrLastAdminProtected) {
		t.Fatalf("expected ErrLastAdminProtected disabling last admin, got %v", err)
	}
	if _, err := store.UpdateUser(ctx, admin.UserID, UserUpdatePatch{Role: &opRole}); !errors.Is(err, ErrLastAdminProtected) {
		t.Fatalf("expected ErrLastAdminProtected demoting last admin, got %v", err)
	}
	if err := store.DeleteUser(ctx, admin.UserID); !errors.Is(err, ErrLastAdminProtected) {
		t.Fatalf("expected ErrLastAdminProtected deleting last admin, got %v", err)
	}

	// 3. Create operator & duplicate rejection
	op, err := store.CreateUser(ctx, ConsoleUser{
		Username:           "OpsUser",
		DisplayName:        "华东运维",
		PasswordHash:       "op-hash",
		Role:               RoleOperator,
		Enabled:            true,
		MustChangePassword: true,
		CreatedBy:          "admin",
	})
	if err != nil {
		t.Fatal(err)
	}
	if op.Username != "opsuser" {
		t.Fatalf("expected lowercased username 'opsuser', got %q", op.Username)
	}
	if _, err := store.CreateUser(ctx, ConsoleUser{Username: "opsuser", PasswordHash: "x", Role: RoleViewer, Enabled: true}); !errors.Is(err, ErrUsernameExists) {
		t.Fatalf("expected ErrUsernameExists, got %v", err)
	}

	// 4. Session create, lookup, revoke on role change & password change
	now := time.Now().UTC().UnixMilli()
	if err := store.CreateSession(ctx, ConsoleSession{
		TokenHash:   "tok-1",
		UserID:      op.UserID,
		CreatedAtMs: now,
		ExpiresAtMs: now + 60_000,
		LastSeenMs:  now,
		ClientIP:    "127.0.0.1",
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateSession(ctx, ConsoleSession{
		TokenHash:   "tok-2",
		UserID:      op.UserID,
		CreatedAtMs: now,
		ExpiresAtMs: now + 60_000,
		LastSeenMs:  now,
	}); err != nil {
		t.Fatal(err)
	}
	if _, u, err := store.GetSessionWithUser(ctx, "tok-1", now); err != nil || u.Username != "opsuser" {
		t.Fatalf("expected valid session lookup, got user=%+v err=%v", u, err)
	}
	// Self password change keeps tok-1 and revokes tok-2
	if err := store.UpdatePassword(ctx, op.UserID, "op-hash-2", false, "tok-1"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.GetSessionWithUser(ctx, "tok-1", now); err != nil {
		t.Fatalf("expected kept session tok-1 to remain valid, got %v", err)
	}
	if _, _, err := store.GetSessionWithUser(ctx, "tok-2", now); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("expected other session tok-2 revoked, got %v", err)
	}

	// Changing role revokes remaining sessions
	viewerRole := RoleViewer
	if _, err := store.UpdateUser(ctx, op.UserID, UserUpdatePatch{Role: &viewerRole}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.GetSessionWithUser(ctx, "tok-1", now); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("expected tok-1 revoked after role change, got %v", err)
	}

	// 5. Login failure lockout and unlock
	var lockedUntil int64
	for i := 1; i <= 5; i++ {
		attempts, lu, err := store.RecordLoginFailure(ctx, op.UserID, 5, 15*time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if attempts != i {
			t.Fatalf("expected attempts=%d, got %d", i, attempts)
		}
		lockedUntil = lu
	}
	if lockedUntil <= now {
		t.Fatalf("expected account to be locked after 5 failures, lockedUntil=%d", lockedUntil)
	}
	unlocked, err := store.UnlockUser(ctx, op.UserID)
	if err != nil || unlocked.LockedUntilMs != 0 || unlocked.FailedLoginAttempts != 0 {
		t.Fatalf("expected unlocked user, got %+v err=%v", unlocked, err)
	}

	// 6. Expired session pruning
	if err := store.CreateSession(ctx, ConsoleSession{
		TokenHash:   "expired-tok",
		UserID:      admin.UserID,
		CreatedAtMs: now - 10_000,
		ExpiresAtMs: now - 1_000,
		LastSeenMs:  now - 10_000,
	}); err != nil {
		t.Fatal(err)
	}
	pruned, err := store.PruneExpiredSessions(ctx, now)
	if err != nil || pruned != 1 {
		t.Fatalf("expected pruned=1, got %d err=%v", pruned, err)
	}

	// 7. Search & role filter
	list, err := store.ListUsers(ctx, "运维", "viewer")
	if err != nil || len(list) != 1 || list[0].Username != "opsuser" {
		t.Fatalf("unexpected filtered list: %+v err=%v", list, err)
	}
}

func TestAuthSidecarDDLsForMySQLAndPostgres(t *testing.T) {
	mysqlDDLs, err := BuildMySQLSystemTableDDLsForInfo("treesync_meta", LegacyMySQL56ServerInfo())
	if err != nil {
		t.Fatal(err)
	}
	joinedMySQL := strings.Join(mysqlDDLs, "\n")
	for _, want := range []string{"`treesync_meta`.`_sync_users`", "`treesync_meta`.`_sync_sessions`", "idx_sync_sessions_user", "idx_sync_sessions_expires"} {
		if !strings.Contains(joinedMySQL, want) {
			t.Fatalf("MySQL DDL missing %q", want)
		}
	}

	pgDDLs, err := BuildPostgresSystemTableDDLs("treesync_meta")
	if err != nil {
		t.Fatal(err)
	}
	joinedPG := strings.Join(pgDDLs, "\n")
	for _, want := range []string{`"treesync_meta"."_sync_users"`, `"treesync_meta"."_sync_sessions"`, "idx_sync_sessions_user", "idx_sync_sessions_expires"} {
		if !strings.Contains(joinedPG, want) {
			t.Fatalf("PostgreSQL DDL missing %q", want)
		}
	}
}
