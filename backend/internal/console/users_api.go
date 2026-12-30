package console

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/treesync/treesync/internal/storage"
)

func (s *Server) handleListUsers(w http.ResponseWriter, r *http.Request) {
	store := s.authStore()
	if store == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("边车库认证存储未就绪"))
		return
	}
	q := truncateString(strings.TrimSpace(r.URL.Query().Get("q")), 1024)
	role := strings.TrimSpace(r.URL.Query().Get("role"))

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	users, err := store.ListUsers(ctx, q, role)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("查询用户列表失败: %w", err))
		return
	}
	nowMs := time.Now().UTC().UnixMilli()
	dtos := make([]consoleUserDTO, 0, len(users))
	for _, u := range users {
		dtos = append(dtos, toConsoleUserDTO(u, nowMs))
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"users": dtos,
		"total": len(dtos),
	})
}

func (s *Server) handleCreateUser(w http.ResponseWriter, r *http.Request) {
	store := s.authStore()
	if store == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("边车库认证存储未就绪"))
		return
	}

	var req struct {
		Username    string           `json:"username"`
		DisplayName string           `json:"display_name"`
		Password    string           `json:"password"`
		Role        storage.UserRole `json:"role"`
		Enabled     *bool            `json:"enabled"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeDecodeErr(w, err, "无效的请求体")
		return
	}
	username, err := validateUsername(req.Username)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if err := validatePassword(req.Password); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	role := req.Role
	if role == "" {
		role = storage.RoleViewer
	}
	if !storage.IsValidRole(role) {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("无效的角色 %q（可选: admin / operator / viewer）", role))
		return
	}
	enabled := true
	if req.Enabled != nil {
		enabled = *req.Enabled
	}
	displayName := strings.TrimSpace(req.DisplayName)
	if len([]rune(displayName)) > 64 {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("显示名称不能超过 64 个字符"))
		return
	}

	passwordHash, err := hashPassword(req.Password)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}

	createdBy := "admin"
	if p, ok := principalFromContext(r.Context()); ok && p.User.Username != "" {
		createdBy = p.User.Username
	}

	created, err := store.CreateUser(r.Context(), storage.ConsoleUser{
		Username:           username,
		DisplayName:        displayName,
		PasswordHash:       passwordHash,
		Role:               role,
		Enabled:            enabled,
		MustChangePassword: true,
		CreatedBy:          createdBy,
	})
	if errors.Is(err, storage.ErrUsernameExists) {
		writeErr(w, http.StatusConflict, fmt.Errorf("用户名 %q 已存在", username))
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("创建用户失败: %w", err))
		return
	}

	nowMs := time.Now().UTC().UnixMilli()
	writeJSON(w, http.StatusCreated, map[string]any{
		"user": toConsoleUserDTO(*created, nowMs),
	})
}

func (s *Server) handleUpdateUser(w http.ResponseWriter, r *http.Request) {
	store := s.authStore()
	if store == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("边车库认证存储未就绪"))
		return
	}
	targetID := strings.TrimSpace(r.PathValue("id"))
	if targetID == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("缺少用户 ID"))
		return
	}

	var req struct {
		DisplayName *string           `json:"display_name"`
		Role        *storage.UserRole `json:"role"`
		Enabled     *bool             `json:"enabled"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeDecodeErr(w, err, "无效的请求体")
		return
	}
	if req.DisplayName == nil && req.Role == nil && req.Enabled == nil {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("未提供任何需要更新的字段"))
		return
	}
	if req.DisplayName != nil && len([]rune(strings.TrimSpace(*req.DisplayName))) > 64 {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("显示名称不能超过 64 个字符"))
		return
	}
	if req.Role != nil && !storage.IsValidRole(*req.Role) {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("无效的角色 %q（可选: admin / operator / viewer）", *req.Role))
		return
	}

	if p, ok := principalFromContext(r.Context()); ok && p.User.UserID == targetID {
		if req.Enabled != nil && !*req.Enabled {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("不能禁用当前登录账号自身"))
			return
		}
		if req.Role != nil && *req.Role != storage.RoleAdmin {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("不能撤销当前登录账号自身的管理员权限"))
			return
		}
	}

	updated, err := store.UpdateUser(r.Context(), targetID, storage.UserUpdatePatch{
		DisplayName: req.DisplayName,
		Role:        req.Role,
		Enabled:     req.Enabled,
	})
	if errors.Is(err, storage.ErrUserNotFound) {
		writeErr(w, http.StatusNotFound, fmt.Errorf("用户不存在"))
		return
	}
	if errors.Is(err, storage.ErrLastAdminProtected) {
		writeErr(w, http.StatusConflict, fmt.Errorf("系统至少需保留一个启用状态的管理员账号"))
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("更新用户失败: %w", err))
		return
	}

	nowMs := time.Now().UTC().UnixMilli()
	writeJSON(w, http.StatusOK, map[string]any{
		"user": toConsoleUserDTO(*updated, nowMs),
	})
}

func (s *Server) handleResetUserPassword(w http.ResponseWriter, r *http.Request) {
	store := s.authStore()
	if store == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("边车库认证存储未就绪"))
		return
	}
	targetID := strings.TrimSpace(r.PathValue("id"))
	if targetID == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("缺少用户 ID"))
		return
	}
	if p, ok := principalFromContext(r.Context()); ok && p.User.UserID == targetID {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("请使用「修改我的密码」接口变更当前登录账号密码，不能通过管理员重置接口重置自身"))
		return
	}

	var req struct {
		Password string `json:"password"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeDecodeErr(w, err, "无效的请求体")
		return
	}
	if err := validatePassword(req.Password); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	hashed, err := hashPassword(req.Password)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}

	err = store.UpdatePassword(r.Context(), targetID, hashed, true, "")
	if errors.Is(err, storage.ErrUserNotFound) {
		writeErr(w, http.StatusNotFound, fmt.Errorf("用户不存在"))
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("重置密码失败: %w", err))
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleUnlockUser(w http.ResponseWriter, r *http.Request) {
	store := s.authStore()
	if store == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("边车库认证存储未就绪"))
		return
	}
	targetID := strings.TrimSpace(r.PathValue("id"))
	if targetID == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("缺少用户 ID"))
		return
	}
	updated, err := store.UnlockUser(r.Context(), targetID)
	if errors.Is(err, storage.ErrUserNotFound) {
		writeErr(w, http.StatusNotFound, fmt.Errorf("用户不存在"))
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("解锁用户失败: %w", err))
		return
	}
	nowMs := time.Now().UTC().UnixMilli()
	writeJSON(w, http.StatusOK, map[string]any{
		"user": toConsoleUserDTO(*updated, nowMs),
	})
}

func (s *Server) handleDeleteUser(w http.ResponseWriter, r *http.Request) {
	store := s.authStore()
	if store == nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("边车库认证存储未就绪"))
		return
	}
	targetID := strings.TrimSpace(r.PathValue("id"))
	if targetID == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("缺少用户 ID"))
		return
	}
	if p, ok := principalFromContext(r.Context()); ok && p.User.UserID == targetID {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("不能删除当前登录账号自身"))
		return
	}
	err := store.DeleteUser(r.Context(), targetID)
	if errors.Is(err, storage.ErrUserNotFound) {
		writeErr(w, http.StatusNotFound, fmt.Errorf("用户不存在"))
		return
	}
	if errors.Is(err, storage.ErrLastAdminProtected) {
		writeErr(w, http.StatusConflict, fmt.Errorf("系统至少需保留一个启用状态的管理员账号"))
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("删除用户失败: %w", err))
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"deleted": targetID})
}
