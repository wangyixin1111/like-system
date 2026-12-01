// Package service 编排点赞业务。点赞/取消的计数变更、去重、事件投递已下沉到
// redisx 的原子 Lua 脚本内，service 层只负责生成事件 ID 并透传。
package service

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"like-system/internal/redisx"
)

// seq 进程内自增，配合纳秒时间戳生成唯一事件 ID。
// 单实例足够；生产多实例应换成雪花算法或 UUID。
var seq atomic.Int64

func genEventID(objID, userID int64) string {
	return fmt.Sprintf("%d:%d:%d:%d", objID, userID, time.Now().UnixNano(), seq.Add(1))
}

// LikeService 提供点赞/取消/计数/查询的业务能力。
type LikeService struct {
	store *redisx.LikeStore
}

// NewLikeService 构造 LikeService。
func NewLikeService(store *redisx.LikeStore) *LikeService {
	return &LikeService{store: store}
}

// Like 点赞。返回新点赞是否成功（false=已点过，幂等）。
func (s *LikeService) Like(ctx context.Context, objID, userID int64) (bool, error) {
	return s.store.Like(ctx, objID, userID, genEventID(objID, userID))
}

// Unlike 取消点赞。返回是否真的取消了一次。
func (s *LikeService) Unlike(ctx context.Context, objID, userID int64) (bool, error) {
	return s.store.Unlike(ctx, objID, userID, genEventID(objID, userID))
}

// Count 查计数。
func (s *LikeService) Count(ctx context.Context, objID int64) (int64, error) {
	return s.store.Count(ctx, objID)
}

// Liked 查是否已点赞。
func (s *LikeService) Liked(ctx context.Context, objID, userID int64) (bool, error) {
	return s.store.Liked(ctx, objID, userID)
}
