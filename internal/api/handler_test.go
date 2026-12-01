package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"like-system/internal/ratelimit"
)

func setupRouter(h *Handler) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.POST("/like", h.Like)
	r.POST("/unlike", h.Unlike)
	r.GET("/count/:objId", h.Count)
	r.GET("/liked", h.Liked)
	return r
}

// 验证非法 JSON 返回 400。
func TestLikeInvalidBody(t *testing.T) {
	h := NewHandler(nil, nil, nil)
	r := setupRouter(h)
	w := httptest.NewRecorder()
	req, _ := http.NewRequest("POST", "/like", strings.NewReader("{bad json"))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("want 400 got %d", w.Code)
	}
}

// 验证 userId/objId 非正数返回 400。
func TestLikeNonPositiveIDs(t *testing.T) {
	h := NewHandler(nil, nil, nil)
	r := setupRouter(h)
	bodies := []string{
		`{"userId":0,"objId":1}`,
		`{"userId":1,"objId":0}`,
		`{"userId":-1,"objId":1}`,
	}
	for _, body := range bodies {
		w := httptest.NewRecorder()
		req, _ := http.NewRequest("POST", "/like", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		r.ServeHTTP(w, req)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("body=%s want 400 got %d", body, w.Code)
		}
	}
}

// 验证 /count 非法 objId 返回 400。
func TestCountInvalidObj(t *testing.T) {
	h := NewHandler(nil, nil, nil)
	r := setupRouter(h)
	for _, p := range []string{"/count/0", "/count/abc"} {
		w := httptest.NewRecorder()
		req, _ := http.NewRequest("GET", p, nil)
		r.ServeHTTP(w, req)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("path=%s want 400 got %d", p, w.Code)
		}
	}
}

// 验证限流命中返回 429（rate=0 恒拒，且不触碰 svc）。
func TestLikeRateLimited(t *testing.T) {
	h := NewHandler(nil, ratelimit.New(0, 0, 10), nil)
	r := setupRouter(h)
	w := httptest.NewRecorder()
	req, _ := http.NewRequest("POST", "/like", strings.NewReader(`{"userId":1,"objId":1}`))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)
	if w.Code != http.StatusTooManyRequests {
		t.Fatalf("want 429 got %d", w.Code)
	}
}
