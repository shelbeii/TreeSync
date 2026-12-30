package console

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/netip"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/version"
	"golang.org/x/crypto/bcrypt"
)

const (
	DefaultAdminUsername   = "admin"
	DefaultAdminPassword   = "Admin@123"
	DefaultSessionTTL      = 24 * time.Hour
	maxSessionLifetime     = 7 * 24 * time.Hour
	sessionTouchInterval   = 5 * time.Minute
	maxFailedLoginAttempts = 5
	loginLockDuration      = 15 * time.Minute
	loginRateLimitWindow   = time.Minute
	loginRateLimitMaxReqs  = 30
	maxTrackedLoginIPs     = 16384
	loginRatePruneInterval = 10 * time.Second
)

func loginUserStripe(username string) int {
	var h uint32 = 2166136261
	for i := 0; i < len(username); i++ {
		h ^= uint32(username[i])
		h *= 16777619
	}
	return int(h & 63)
}

var (
	validUsernameRe = regexp.MustCompile(`^[a-zA-Z0-9._-]{3,64}$`)
	// Precomputed dummy bcrypt hash used when a username does not exist to mitigate timing enumeration.
	dummyPasswordHash []byte
)

func init() {
	h, err := bcrypt.GenerateFromPassword([]byte("TreeSync-Dummy-Timing-Guard!"), bcrypt.DefaultCost)
	if err == nil {
		dummyPasswordHash = h
	}
}

type authPrincipal struct {
	User      storage.ConsoleUser
	TokenHash string
	Role      string
}

type authPrincipalKey struct{}

type auditIdentity struct {
	Username string
	Role     string
}

type auditIdentityKey struct{}

func principalFromContext(ctx context.Context) (*authPrincipal, bool) {
	p, ok := ctx.Value(authPrincipalKey{}).(*authPrincipal)
	return p, ok && p != nil
}

func setAuditIdentity(ctx context.Context, username, role string) {
	if id, ok := ctx.Value(auditIdentityKey{}).(*auditIdentity); ok && id != nil {
		id.Username = username
		id.Role = role
	}
}

type consoleUserDTO struct {
	ID                  string           `json:"id"`
	Username            string           `json:"username"`
	DisplayName         string           `json:"display_name"`
	Role                storage.UserRole `json:"role"`
	Enabled             bool             `json:"enabled"`
	MustChangePassword  bool             `json:"must_change_password"`
	Locked              bool             `json:"locked"`
	LockedUntil         string           `json:"locked_until,omitempty"`
	FailedLoginAttempts int              `json:"failed_login_attempts"`
	LastLoginAt         string           `json:"last_login_at,omitempty"`
	CreatedAt           string           `json:"created_at"`
	UpdatedAt           string           `json:"updated_at,omitempty"`
	CreatedBy           string           `json:"created_by,omitempty"`
}

func toConsoleUserDTO(u storage.ConsoleUser, nowMs int64) consoleUserDTO {
	dto := consoleUserDTO{
		ID:                  u.UserID,
		Username:            u.Username,
		DisplayName:         u.DisplayName,
		Role:                u.Role,
		Enabled:             u.Enabled,
		MustChangePassword:  u.MustChangePassword,
		Locked:              u.LockedUntilMs > nowMs,
		FailedLoginAttempts: u.FailedLoginAttempts,
		CreatedBy:           u.CreatedBy,
	}
	if u.LockedUntilMs > nowMs {
		dto.LockedUntil = time.UnixMilli(u.LockedUntilMs).UTC().Format(time.RFC3339)
	}
	if u.LastLoginAtMs > 0 {
		dto.LastLoginAt = time.UnixMilli(u.LastLoginAtMs).UTC().Format(time.RFC3339)
	}
	if u.CreatedAtMs > 0 {
		dto.CreatedAt = time.UnixMilli(u.CreatedAtMs).UTC().Format(time.RFC3339)
	}
	if u.UpdatedAtMs > 0 {
		dto.UpdatedAt = time.UnixMilli(u.UpdatedAtMs).UTC().Format(time.RFC3339)
	}
	return dto
}

func hashSessionToken(rawToken string) string {
	sum := sha256.Sum256([]byte(rawToken))
	return hex.EncodeToString(sum[:])
}

func generateSessionToken() (raw string, hash string, err error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", "", err
	}
	raw = "ts_" + base64.RawURLEncoding.EncodeToString(buf)
	return raw, hashSessionToken(raw), nil
}

func hashPassword(plain string) (string, error) {
	if err := validatePassword(plain); err != nil {
		return "", err
	}
	hashed, err := bcrypt.GenerateFromPassword([]byte(plain), bcrypt.DefaultCost)
	if err != nil {
		return "", err
	}
	return string(hashed), nil
}

func validateUsername(raw string) (string, error) {
	norm := strings.ToLower(strings.TrimSpace(raw))
	if !validUsernameRe.MatchString(norm) {
		return "", fmt.Errorf("用户名需为 3~64 位字母、数字或 . _ - 字符")
	}
	return norm, nil
}

func validatePassword(plain string) error {
	if utf8.RuneCountInString(plain) < 8 {
		return fmt.Errorf("密码长度至少为 8 位")
	}
	if len([]byte(plain)) > 72 {
		return fmt.Errorf("密码长度不能超过 72 字节")
	}
	return nil
}

func clientIPKey(r *http.Request) string {
	host := strings.TrimSpace(r.RemoteAddr)
	if h, _, err := net.SplitHostPort(host); err == nil && h != "" {
		host = h
	}
	// Normalize IPv6 clients to their /64 prefix so a single IPv6 /64 allocation cannot
	// flood maxTrackedLoginIPs with distinct /128 addresses and lock out legitimate admins.
	if addr, err := netip.ParseAddr(host); err == nil {
		addr = addr.Unmap()
		if addr.Is6() {
			return netip.PrefixFrom(addr, 64).Masked().String()
		}
		return addr.String()
	}
	return host
}

func (s *Server) allowLoginAttempt(ip string, now time.Time) bool {
	if ip == "" {
		return true
	}
	cutoff := now.Add(-loginRateLimitWindow)
	s.loginLimitMu.Lock()
	defer s.loginLimitMu.Unlock()
	if s.loginAttempts == nil {
		s.loginAttempts = make(map[string][]time.Time)
	}
	// Rate-limit full map sweeps strictly by cooldown (10s normally, 1s minimum when at capacity)
	// so distributed floods can never trigger O(N) global-mutex scans on every incoming request!
	pruneInterval := loginRatePruneInterval
	if len(s.loginAttempts) >= maxTrackedLoginIPs {
		pruneInterval = time.Second
	}
	if len(s.loginAttempts) > 1024 && now.Sub(s.loginLastPruneAt) >= pruneInterval {
		s.loginLastPruneAt = now
		for k, ts := range s.loginAttempts {
			if len(ts) == 0 || ts[len(ts)-1].Before(cutoff) {
				delete(s.loginAttempts, k)
			}
		}
	}
	prev, exists := s.loginAttempts[ip]
	if !exists && len(s.loginAttempts) >= maxTrackedLoginIPs {
		return false
	}
	kept := prev[:0]
	for _, t := range prev {
		if t.After(cutoff) {
			kept = append(kept, t)
		}
	}
	if len(kept) >= loginRateLimitMaxReqs {
		s.loginAttempts[ip] = kept
		return false
	}
	s.loginAttempts[ip] = append(kept, now)
	return true
}

func truncateString(s string, maxBytes int) string {
	s = strings.ToValidUTF8(s, "")
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	// Truncate strictly on UTF-8 rune boundaries so PostgreSQL never rejects partial multi-byte sequences (SQLSTATE 22021).
	n := 0
	for i := range s {
		if i > maxBytes {
			break
		}
		n = i
	}
	return s[:n]
}

func (s *Server) authStore() storage.AuthStore {
	if s.store != nil {
		return s.store
	}
	if s.mgr == nil {
		return nil
	}
	root := s.mgr.RootAgent()
	if root == nil || root.Engine == nil {
		return nil
	}
	return storage.NewAuthStore(root.Engine.DB())
}

func (s *Server) consoleAuthEnabled() bool {
	return !s.opts.DisableAuth
}

func (s *Server) authEnabled() bool {
	return s.consoleAuthEnabled() || s.opts.MetricsToken != ""
}

func (s *Server) effectiveSessionTTL() time.Duration {
	if s.opts.SessionTTL > 0 {
		return s.opts.SessionTTL
	}
	return DefaultSessionTTL
}

// DefaultAdminSeeded reports whether this server instance freshly created the initial admin account.
func (s *Server) DefaultAdminSeeded() bool {
	s.adminSeedMu.Lock()
	defer s.adminSeedMu.Unlock()
	return s.adminSeeded
}

func (s *Server) ensureDefaultAdminSeeded(ctx context.Context) error {
	if !s.consoleAuthEnabled() {
		return nil
	}
	store := s.authStore()
	if store == nil {
		return nil
	}

	s.adminSeedMu.Lock()
	defer s.adminSeedMu.Unlock()

	if s.adminChecked {
		return nil
	}
	count, err := store.CountUsers(ctx)
	if err != nil {
		return err
	}
	if count > 0 {
		s.adminChecked = true
		return nil
	}

	username := strings.ToLower(strings.TrimSpace(s.opts.DefaultAdminUsername))
	if username == "" {
		username = DefaultAdminUsername
	}
	password := s.opts.DefaultAdminPassword
	usingDefaultPassword := false
	if password == "" {
		password = DefaultAdminPassword
		usingDefaultPassword = true
	}
	mustChange := true
	if s.opts.DefaultAdminMustChangePassword != nil {
		mustChange = *s.opts.DefaultAdminMustChangePassword
	}

	hashed, err := hashPassword(password)
	if err != nil {
		return fmt.Errorf("hash default admin password: %w", err)
	}
	created, err := store.EnsureDefaultAdmin(ctx, username, "系统管理员", hashed, mustChange)
	if err != nil {
		return err
	}
	s.adminChecked = true
	if created {
		s.adminSeeded = true
		if usingDefaultPassword {
			log.Printf("[TreeSync Auth] 已在边车库初始化默认管理员账号: username=%s password=%s (首次登录需强制修改密码)", username, DefaultAdminPassword)
		} else {
			log.Printf("[TreeSync Auth] 已在边车库初始化初始管理员账号: username=%s (must_change_password=%v)", username, mustChange)
		}
	}
	return nil
}

// extractRequestToken reads credentials strictly from request headers (never URL query parameters)
// so control-plane session and metrics tokens are never leaked into browser history or proxy access logs.
func extractRequestToken(r *http.Request) string {
	if auth := strings.TrimSpace(r.Header.Get("Authorization")); auth != "" {
		if len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
			return strings.TrimSpace(auth[7:])
		}
		return auth
	}
	if tok := strings.TrimSpace(r.Header.Get("X-TreeSync-Token")); tok != "" {
		return tok
	}
	return ""
}

func (s *Server) isMetricsToken(token string) bool {
	return token != "" && s.opts.MetricsToken != "" && subtle.ConstantTimeCompare([]byte(token), []byte(s.opts.MetricsToken)) == 1
}

func (s *Server) effectiveMaxSessionLifetime() time.Duration {
	if ttl := s.effectiveSessionTTL(); ttl > maxSessionLifetime {
		return ttl
	}
	return maxSessionLifetime
}

func (s *Server) resolveSessionPrincipal(ctx context.Context, token string) (*authPrincipal, *storage.ConsoleSession, error) {
	if token == "" {
		return nil, nil, storage.ErrSessionNotFound
	}
	store := s.authStore()
	if store == nil {
		return nil, nil, fmt.Errorf("auth store unavailable")
	}
	nowMs := time.Now().UTC().UnixMilli()
	hash := hashSessionToken(token)
	sess, user, err := store.GetSessionWithUser(ctx, hash, nowMs)
	if err != nil {
		return nil, nil, err
	}
	if !user.Enabled {
		return nil, nil, storage.ErrSessionNotFound
	}
	if sess.CreatedAtMs > 0 && nowMs-sess.CreatedAtMs > s.effectiveMaxSessionLifetime().Milliseconds() {
		return nil, nil, storage.ErrSessionNotFound
	}
	return &authPrincipal{
		User:      *user,
		TokenHash: hash,
		Role:      string(user.Role),
	}, sess, nil
}

func (s *Server) maybeTouchSession(ctx context.Context, sess *storage.ConsoleSession) {
	if sess == nil {
		return
	}
	now := time.Now().UTC()
	nowMs := now.UnixMilli()
	if nowMs-sess.LastSeenMs < sessionTouchInterval.Milliseconds() {
		return
	}
	// Avoid writing on warm standby replicas.
	if s.mgr != nil {
		if root := s.mgr.RootAgent(); root != nil {
			fencedCtx, leader := root.LeaderWriteContext(ctx)
			if !leader {
				return
			}
			ctx = fencedCtx
		}
	}
	if store := s.authStore(); store != nil {
		newExpMs := now.Add(s.effectiveSessionTTL()).UnixMilli()
		if sess.CreatedAtMs > 0 {
			hardCapMs := sess.CreatedAtMs + s.effectiveMaxSessionLifetime().Milliseconds()
			if newExpMs > hardCapMs {
				newExpMs = hardCapMs
			}
		}
		_ = store.TouchSession(ctx, sess.TokenHash, nowMs, newExpMs)
	}
}

func (s *Server) withAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !s.authEnabled() {
			synthetic := &authPrincipal{
				User: storage.ConsoleUser{
					UserID:      "local-admin",
					Username:    "admin",
					DisplayName: "系统管理员",
					Role:        storage.RoleAdmin,
					Enabled:     true,
				},
				Role: string(storage.RoleAdmin),
			}
			setAuditIdentity(r.Context(), synthetic.User.Username, synthetic.Role)
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), authPrincipalKey{}, synthetic)))
			return
		}

		// Public health, readiness, root info, auth status, and login remain open.
		switch r.URL.Path {
		case "/", "/healthz", "/readyz", "/api/v1/auth/status", "/api/v1/auth/login":
			next.ServeHTTP(w, r)
			return
		}

		tok := extractRequestToken(r)
		if s.isMetricsToken(tok) {
			setAuditIdentity(r.Context(), "metrics-token", "metrics")
			if r.URL.Path == "/metrics" && (r.Method == http.MethodGet || r.Method == http.MethodHead) {
				next.ServeHTTP(w, r)
				return
			}
			writeJSON(w, http.StatusForbidden, map[string]any{
				"error": "当前为专用监控指标令牌（metrics），仅允许 GET /metrics",
				"role":  "metrics",
			})
			return
		}

		if r.URL.Path == "/metrics" && !s.consoleAuthEnabled() {
			writeJSON(w, http.StatusUnauthorized, map[string]any{
				"error":         "需要认证访问监控指标接口，请通过 Authorization 请求头提供有效令牌",
				"auth_required": true,
			})
			return
		}

		if !s.consoleAuthEnabled() {
			synthetic := &authPrincipal{
				User: storage.ConsoleUser{
					UserID:      "local-admin",
					Username:    "admin",
					DisplayName: "系统管理员",
					Role:        storage.RoleAdmin,
					Enabled:     true,
				},
				Role: string(storage.RoleAdmin),
			}
			setAuditIdentity(r.Context(), synthetic.User.Username, synthetic.Role)
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), authPrincipalKey{}, synthetic)))
			return
		}

		principal, sess, err := s.resolveSessionPrincipal(r.Context(), tok)
		if err != nil {
			msg := "请先登录控制台"
			if r.URL.Path == "/metrics" {
				msg = "需要认证访问监控指标接口，请登录后或使用专用监控指标令牌访问"
			}
			writeJSON(w, http.StatusUnauthorized, map[string]any{
				"error":         msg,
				"auth_required": true,
			})
			return
		}

		if !principal.User.MustChangePassword {
			s.maybeTouchSession(r.Context(), sess)
		}
		setAuditIdentity(r.Context(), principal.User.Username, principal.Role)
		r = r.WithContext(context.WithValue(r.Context(), authPrincipalKey{}, principal))

		// Gate accounts that must change their password before accessing any operational endpoint.
		if principal.User.MustChangePassword {
			if r.URL.Path != "/api/v1/auth/logout" && r.URL.Path != "/api/v1/auth/change-password" {
				writeJSON(w, http.StatusForbidden, map[string]any{
					"error":                "首次登录或密码被重置后需先修改密码",
					"must_change_password": true,
					"role":                 principal.Role,
				})
				return
			}
		}

		// User management endpoints are strictly restricted to admin role.
		if r.URL.Path == "/api/v1/users" || strings.HasPrefix(r.URL.Path, "/api/v1/users/") {
			if principal.User.Role != storage.RoleAdmin {
				writeJSON(w, http.StatusForbidden, map[string]any{
					"error": "仅系统管理员有权执行用户与权限管理操作",
					"role":  principal.Role,
				})
				return
			}
			next.ServeHTTP(w, r)
			return
		}

		// Fail-closed RBAC allowlist: reject unknown/corrupted roles, restrict audit detail views and
		// mutating operations strictly to RoleAdmin / RoleOperator.
		switch principal.User.Role {
		case storage.RoleAdmin, storage.RoleOperator:
			next.ServeHTTP(w, r)
			return
		case storage.RoleViewer:
			if strings.HasPrefix(r.URL.Path, auditReportPath) {
				writeErr(w, http.StatusForbidden, fmt.Errorf("需要管理员或运维操作员权限查看对账报告明细"))
				return
			}
			if r.URL.Path != "/api/v1/auth/logout" && r.URL.Path != "/api/v1/auth/change-password" &&
				r.Method != http.MethodGet && r.Method != http.MethodHead {
				writeJSON(w, http.StatusForbidden, map[string]any{
					"error": "当前账号为只读观察员（viewer），无权执行写操作或配置变更",
					"role":  principal.Role,
				})
				return
			}
			next.ServeHTTP(w, r)
			return
		default:
			writeJSON(w, http.StatusForbidden, map[string]any{
				"error": "当前账号角色无权访问此接口",
				"role":  principal.Role,
			})
			return
		}
	})
}

func (s *Server) handleAuthStatus(w http.ResponseWriter, r *http.Request) {
	authReq := s.consoleAuthEnabled()
	if !authReq {
		writeJSON(w, http.StatusOK, map[string]any{
			"auth_required":  false,
			"auth_mode":      "account",
			"authenticated":  true,
			"role":           string(storage.RoleAdmin),
			"user":           nil,
			"demo_endpoints": s.opts.EnableDemoEndpoints,
			"version":        version.Version,
		})
		return
	}

	tok := extractRequestToken(r)
	if s.isMetricsToken(tok) {
		writeJSON(w, http.StatusOK, map[string]any{
			"auth_required":  true,
			"auth_mode":      "account",
			"authenticated":  false,
			"role":           "",
			"user":           nil,
			"demo_endpoints": s.opts.EnableDemoEndpoints,
			"version":        version.Version,
		})
		return
	}

	principal, _, err := s.resolveSessionPrincipal(r.Context(), tok)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"auth_required":  true,
			"auth_mode":      "account",
			"authenticated":  false,
			"role":           "",
			"user":           nil,
			"demo_endpoints": s.opts.EnableDemoEndpoints,
			"version":        version.Version,
		})
		return
	}

	nowMs := time.Now().UTC().UnixMilli()
	writeJSON(w, http.StatusOK, map[string]any{
		"auth_required":  true,
		"auth_mode":      "account",
		"authenticated":  true,
		"role":           principal.Role,
		"user":           toConsoleUserDTO(principal.User, nowMs),
		"demo_endpoints": s.opts.EnableDemoEndpoints,
		"version":        version.Version,
	})
}

func (s *Server) handleLogin(w http.ResponseWriter, r *http.Request) {
	if !s.allowLoginAttempt(clientIPKey(r), time.Now().UTC()) {
		writeJSON(w, http.StatusTooManyRequests, map[string]any{
			"error": "当前 IP 登录请求过于频繁，请 1 分钟后重试",
		})
		return
	}
	store := s.authStore()
	if store == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("边车库认证存储未就绪"))
		return
	}
	if err := s.ensureDefaultAdminSeeded(r.Context()); err != nil {
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("初始化默认管理员失败: %w", err))
		return
	}

	var req struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeDecodeErr(w, err, "无效的登录请求体")
		return
	}
	username := strings.ToLower(strings.TrimSpace(req.Username))
	if username == "" || req.Password == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("请输入账号和密码"))
		return
	}

	setAuditIdentity(r.Context(), username, "login")

	// Serialize login verification per normalized username stripe to eliminate concurrent 30x lockout TOCTOU bypasses.
	// Unlock explicitly BEFORE running dummy bcrypt on non-existent/disabled/locked accounts so colliding
	// bogus usernames cannot stall real accounts sharing the same 1/64 lock stripe!
	userMu := &s.loginUserLocks[loginUserStripe(username)]
	userMu.Lock()
	locked := true
	unlockUser := func() {
		if locked {
			locked = false
			userMu.Unlock()
		}
	}
	defer unlockUser()

	user, err := store.GetUserByUsername(r.Context(), username)
	if errors.Is(err, storage.ErrUserNotFound) {
		unlockUser()
		if len(dummyPasswordHash) > 0 {
			_ = bcrypt.CompareHashAndPassword(dummyPasswordHash, []byte(req.Password))
		}
		writeErr(w, http.StatusUnauthorized, fmt.Errorf("账号或密码错误"))
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("查询账号信息失败: %w", err))
		return
	}

	if !user.Enabled {
		unlockUser()
		if len(dummyPasswordHash) > 0 {
			_ = bcrypt.CompareHashAndPassword(dummyPasswordHash, []byte(req.Password))
		}
		writeErr(w, http.StatusForbidden, fmt.Errorf("该账号已被管理员禁用，请联系系统管理员"))
		return
	}

	now := time.Now().UTC()
	nowMs := now.UnixMilli()
	if user.LockedUntilMs > nowMs {
		unlockUser()
		if len(dummyPasswordHash) > 0 {
			_ = bcrypt.CompareHashAndPassword(dummyPasswordHash, []byte(req.Password))
		}
		remainMin := int((user.LockedUntilMs-nowMs)/60000) + 1
		writeJSON(w, http.StatusTooManyRequests, map[string]any{
			"error":        fmt.Sprintf("连续登录失败次数过多，账号已锁定，请约 %d 分钟后重试或联系管理员解锁", remainMin),
			"locked_until": time.UnixMilli(user.LockedUntilMs).UTC().Format(time.RFC3339),
		})
		return
	}

	if err := bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte(req.Password)); err != nil {
		attempts, lockedUntilMs, recErr := store.RecordLoginFailure(r.Context(), user.UserID, maxFailedLoginAttempts, loginLockDuration)
		if recErr == nil && lockedUntilMs > nowMs {
			writeJSON(w, http.StatusTooManyRequests, map[string]any{
				"error":        fmt.Sprintf("连续密码错误 %d 次，账号已临时锁定 15 分钟，请联系管理员解锁或稍后重试", attempts),
				"locked_until": time.UnixMilli(lockedUntilMs).UTC().Format(time.RFC3339),
			})
			return
		}
		remaining := maxFailedLoginAttempts - attempts
		if recErr == nil && remaining > 0 && remaining <= 2 {
			writeErr(w, http.StatusUnauthorized, fmt.Errorf("账号或密码错误（再错 %d 次将临时锁定账号）", remaining))
			return
		}
		writeErr(w, http.StatusUnauthorized, fmt.Errorf("账号或密码错误"))
		return
	}

	rawToken, tokenHash, err := generateSessionToken()
	if err != nil {
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("签发登录会话失败: %w", err))
		return
	}
	expiresAt := now.Add(s.effectiveSessionTTL())
	sess := storage.ConsoleSession{
		TokenHash:   tokenHash,
		UserID:      user.UserID,
		CreatedAtMs: nowMs,
		ExpiresAtMs: expiresAt.UnixMilli(),
		LastSeenMs:  nowMs,
		ClientIP:    truncateString(r.RemoteAddr, 128),
		UserAgent:   truncateString(r.UserAgent(), 255),
	}
	if err := store.CreateSessionForVerifiedLogin(r.Context(), sess, user.PasswordHash, nowMs); err != nil {
		if errors.Is(err, storage.ErrSessionNotFound) || errors.Is(err, storage.ErrUserNotFound) {
			writeErr(w, http.StatusUnauthorized, fmt.Errorf("账号状态或密码已变更，请重新登录"))
			return
		}
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("保存登录会话失败: %w", err))
		return
	}
	unlockUser()
	// Run expired-session pruning outside userMu and throttled to at most once per minute.
	shouldPrune := false
	s.loginLimitMu.Lock()
	if s.sessionPruneAt.IsZero() || now.Sub(s.sessionPruneAt) >= time.Minute {
		s.sessionPruneAt = now
		shouldPrune = true
	}
	s.loginLimitMu.Unlock()
	if shouldPrune {
		_, _ = store.PruneExpiredSessions(r.Context(), nowMs)
	}

	user.FailedLoginAttempts = 0
	user.LockedUntilMs = 0
	user.LastLoginAtMs = nowMs
	setAuditIdentity(r.Context(), user.Username, string(user.Role))

	writeJSON(w, http.StatusOK, map[string]any{
		"token":      rawToken,
		"expires_at": expiresAt.Format(time.RFC3339),
		"user":       toConsoleUserDTO(*user, nowMs),
	})
}

func (s *Server) handleLogout(w http.ResponseWriter, r *http.Request) {
	principal, ok := principalFromContext(r.Context())
	if !ok {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
		return
	}
	if store := s.authStore(); store != nil && principal.TokenHash != "" {
		if err := store.DeleteSession(r.Context(), principal.TokenHash); err != nil && !errors.Is(err, storage.ErrSessionNotFound) {
			code := http.StatusInternalServerError
			if errors.Is(err, storage.ErrLeaseFenced) {
				code = http.StatusServiceUnavailable
			}
			writeErr(w, code, fmt.Errorf("注销登录会话失败: %w", err))
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleChangePassword(w http.ResponseWriter, r *http.Request) {
	principal, ok := principalFromContext(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, fmt.Errorf("未登录"))
		return
	}
	if !s.allowLoginAttempt(clientIPKey(r), time.Now().UTC()) {
		writeErr(w, http.StatusTooManyRequests, fmt.Errorf("密码修改请求过于频繁，请 1 分钟后再试"))
		return
	}
	store := s.authStore()
	if store == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("边车库认证存储未就绪"))
		return
	}

	var req struct {
		CurrentPassword string `json:"current_password"`
		NewPassword     string `json:"new_password"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeDecodeErr(w, err, "无效的请求体")
		return
	}
	if req.CurrentPassword == "" || req.NewPassword == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("请填写当前密码与新密码"))
		return
	}
	if err := validatePassword(req.NewPassword); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if req.CurrentPassword == req.NewPassword {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("新密码不能与当前密码相同"))
		return
	}

	// Serialize per-user password change with login/lockout stripe and enforce atomic password+session rotation
	// so stolen-session callers can neither brute-force current_password nor beat concurrent admin resets/demotions!
	userMu := &s.loginUserLocks[loginUserStripe(strings.ToLower(strings.TrimSpace(principal.User.Username)))]
	userMu.Lock()
	defer userMu.Unlock()

	user, err := store.GetUserByID(r.Context(), principal.User.UserID)
	if err != nil {
		writeErr(w, http.StatusUnauthorized, fmt.Errorf("账号不存在"))
		return
	}
	now := time.Now().UTC()
	nowMs := now.UnixMilli()
	if !user.Enabled {
		writeErr(w, http.StatusForbidden, fmt.Errorf("该账号已被管理员禁用，请联系系统管理员"))
		return
	}
	if user.LockedUntilMs > nowMs {
		remainMin := int((user.LockedUntilMs-nowMs)/60000) + 1
		writeJSON(w, http.StatusTooManyRequests, map[string]any{
			"error":        fmt.Sprintf("连续密码验证失败次数过多，账号已锁定，请约 %d 分钟后重试或联系管理员解锁", remainMin),
			"locked_until": time.UnixMilli(user.LockedUntilMs).UTC().Format(time.RFC3339),
		})
		return
	}
	if err := bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte(req.CurrentPassword)); err != nil {
		attempts, lockedUntilMs, recErr := store.RecordLoginFailure(r.Context(), user.UserID, maxFailedLoginAttempts, loginLockDuration)
		if recErr == nil && lockedUntilMs > nowMs {
			_ = store.DeleteUserSessions(r.Context(), user.UserID)
			writeJSON(w, http.StatusTooManyRequests, map[string]any{
				"error":        fmt.Sprintf("连续当前密码错误 %d 次，账号已临时锁定 15 分钟并吊销会话，请联系管理员解锁或稍后重试", attempts),
				"locked_until": time.UnixMilli(lockedUntilMs).UTC().Format(time.RFC3339),
			})
			return
		}
		writeErr(w, http.StatusBadRequest, fmt.Errorf("当前密码不正确"))
		return
	}

	newHash, err := hashPassword(req.NewPassword)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}

	// Atomically verify enabled+unlocked+oldHash, update password, revoke prior sessions, and mint rotated session.
	now = time.Now().UTC()
	nowMs = now.UnixMilli()
	expiresAt := now.Add(s.effectiveSessionTTL())
	newRawToken, newTokenHash, err := generateSessionToken()
	if err != nil {
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("轮换登录会话失败: %w", err))
		return
	}
	newSess := storage.ConsoleSession{
		TokenHash:   newTokenHash,
		UserID:      user.UserID,
		CreatedAtMs: nowMs,
		ExpiresAtMs: expiresAt.UnixMilli(),
		LastSeenMs:  nowMs,
		ClientIP:    truncateString(r.RemoteAddr, 128),
		UserAgent:   truncateString(r.UserAgent(), 255),
	}
	if err := store.ChangePasswordAndRotateSession(r.Context(), user.UserID, user.PasswordHash, newHash, newSess, nowMs); err != nil {
		if errors.Is(err, storage.ErrSessionNotFound) || errors.Is(err, storage.ErrUserNotFound) {
			writeErr(w, http.StatusUnauthorized, fmt.Errorf("账号状态或密码已变更，请重新登录"))
			return
		}
		code := http.StatusInternalServerError
		if errors.Is(err, storage.ErrLeaseFenced) {
			code = http.StatusServiceUnavailable
		}
		writeErr(w, code, fmt.Errorf("更新密码失败: %w", err))
		return
	}

	user.MustChangePassword = false
	user.FailedLoginAttempts = 0
	user.LockedUntilMs = 0
	user.UpdatedAtMs = nowMs

	writeJSON(w, http.StatusOK, map[string]any{
		"status":     "ok",
		"token":      newRawToken,
		"expires_at": expiresAt.Format(time.RFC3339),
		"user":       toConsoleUserDTO(*user, nowMs),
	})
}
