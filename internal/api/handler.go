// Package api 定义 HTTP 接口与中间件。
package api

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"

	"like-system/internal/metrics"
	"like-system/internal/ratelimit"
	"like-system/internal/service"
)

// Handler 持有业务服务。
type Handler struct {
	svc     *service.LikeService
	limiter *ratelimit.Limiter
	ready   func(ctx context.Context) error // nil 表示无需依赖检查
}

// NewHandler 构造 Handler。
func NewHandler(svc *service.LikeService, limiter *ratelimit.Limiter, ready func(context.Context) error) *Handler {
	return &Handler{svc: svc, limiter: limiter, ready: ready}
}

type likeReq struct {
	UserID int64 `json:"userId"`
	ObjID  int64 `json:"objId"`
}

// Like POST /like 点赞。
func (h *Handler) Like(c *gin.Context) {
	var req likeReq
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	if !validIDs(req.UserID, req.ObjID) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "userId and objId must be positive"})
		return
	}
	if h.limiter != nil && !h.limiter.Allow(req.ObjID) {
		c.JSON(http.StatusTooManyRequests, gin.H{"error": "rate limited"})
		return
	}
	liked, err := h.svc.Like(c.Request.Context(), req.ObjID, req.UserID)
	if err != nil {
		slog.Error("like", "obj", req.ObjID, "user", req.UserID, "err", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	metrics.LikeOps.WithLabelValues("like", resLabel(liked)).Inc()
	c.JSON(http.StatusOK, gin.H{"liked": liked})
}

// Unlike POST /unlike 取消点赞。
func (h *Handler) Unlike(c *gin.Context) {
	var req likeReq
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	if !validIDs(req.UserID, req.ObjID) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "userId and objId must be positive"})
		return
	}
	if h.limiter != nil && !h.limiter.Allow(req.ObjID) {
		c.JSON(http.StatusTooManyRequests, gin.H{"error": "rate limited"})
		return
	}
	unliked, err := h.svc.Unlike(c.Request.Context(), req.ObjID, req.UserID)
	if err != nil {
		slog.Error("unlike", "obj", req.ObjID, "user", req.UserID, "err", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	metrics.LikeOps.WithLabelValues("unlike", resLabel(unliked)).Inc()
	c.JSON(http.StatusOK, gin.H{"unliked": unliked})
}

// Count GET /count/:objId 查计数。
func (h *Handler) Count(c *gin.Context) {
	objID, err := strconv.ParseInt(c.Param("objId"), 10, 64)
	if err != nil || objID <= 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid objId"})
		return
	}
	n, err := h.svc.Count(c.Request.Context(), objID)
	if err != nil {
		slog.Error("count", "obj", objID, "err", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"objId": objID, "count": n})
}

// Liked GET /liked?userId=&objId= 查是否已点赞。
func (h *Handler) Liked(c *gin.Context) {
	userID, err1 := strconv.ParseInt(c.Query("userId"), 10, 64)
	objID, err2 := strconv.ParseInt(c.Query("objId"), 10, 64)
	if err1 != nil || err2 != nil || !validIDs(userID, objID) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid userId/objId"})
		return
	}
	ok, err := h.svc.Liked(c.Request.Context(), objID, userID)
	if err != nil {
		slog.Error("liked", "obj", objID, "user", userID, "err", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"liked": ok})
}

// Healthz 存活探针：进程能响应即 200。
func (h *Handler) Healthz(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

// Readyz 就绪探针：依赖（Redis/MySQL）都通才 200。
func (h *Handler) Readyz(c *gin.Context) {
	if h.ready == nil {
		c.JSON(http.StatusOK, gin.H{"status": "ready"})
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
	defer cancel()
	if err := h.ready(ctx); err != nil {
		slog.Error("readiness failed", "err", err)
		c.JSON(http.StatusServiceUnavailable, gin.H{"status": "not ready"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"status": "ready"})
}

func validIDs(ids ...int64) bool {
	for _, id := range ids {
		if id <= 0 {
			return false
		}
	}
	return true
}

func resLabel(ok bool) string {
	if ok {
		return "ok"
	}
	return "dup"
}

// ---- 中间件 ----

var reqSeq atomic.Uint64

func newRequestID() string {
	return fmt.Sprintf("%d-%d", time.Now().UnixNano(), reqSeq.Add(1))
}

// RequestID 注入/透传请求 ID，写入响应头与日志上下文。
func RequestID() gin.HandlerFunc {
	return func(c *gin.Context) {
		id := c.GetHeader("X-Request-ID")
		if id == "" {
			id = newRequestID()
		}
		c.Set("request_id", id)
		c.Writer.Header().Set("X-Request-ID", id)
		c.Next()
	}
}

// Metrics 记录 HTTP 请求计数与耗时。
func Metrics() gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		path := c.FullPath()
		if path == "" {
			path = c.Request.URL.Path
		}
		status := strconv.Itoa(c.Writer.Status())
		metrics.HTTPRequests.WithLabelValues(c.Request.Method, path, status).Inc()
		metrics.HTTPDuration.WithLabelValues(c.Request.Method, path).Observe(time.Since(start).Seconds())
	}
}

// RequestLogger 结构化请求日志。
func RequestLogger() gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		slog.Info("http",
			"method", c.Request.Method,
			"path", c.Request.URL.Path,
			"status", c.Writer.Status(),
			"latency_ms", time.Since(start).Milliseconds(),
			"request_id", c.GetString("request_id"),
		)
	}
}
