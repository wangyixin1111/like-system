// Package store 负责把点赞事件幂等落库到 MySQL。
package store

import (
	"context"
	"time"

	"gorm.io/gorm"

	"like-system/internal/metrics"
	"like-system/internal/model"
)

// 以下结构体镜像 init.sql 的表结构，便于文档化与后续类型化查询；
// 表结构以 init.sql 为准（由 docker-compose 首启时执行）。
//
// LikeLog 事件溯源明细表：点赞 +1、取消 -1 各一条。
type LikeLog struct {
	ID        uint64    `gorm:"column:id;primaryKey"`
	EventID   string    `gorm:"column:event_id;type:varchar(64);not null;uniqueIndex:uk_event"`
	UserID    int64     `gorm:"column:user_id;not null"`
	ObjID     int64     `gorm:"column:obj_id;not null;index:idx_obj"`
	Action    int8      `gorm:"column:action;not null"`
	CreatedAt time.Time `gorm:"column:created_at"`
}

// TableName 指定表名。
func (LikeLog) TableName() string { return "like_log" }

// LikeCount 聚合计数表，最终与 Redis like:count 一致。
type LikeCount struct {
	ObjID     int64     `gorm:"column:obj_id;primaryKey"`
	LikeCount int64     `gorm:"column:like_count;not null;default:0"`
	UpdatedAt time.Time `gorm:"column:updated_at"`
}

// TableName 指定表名。
func (LikeCount) TableName() string { return "like_count" }

// MySQLStore 负责把事件幂等落库。
type MySQLStore struct {
	db *gorm.DB
}

// NewMySQLStore 构造 MySQLStore。
func NewMySQLStore(db *gorm.DB) *MySQLStore { return &MySQLStore{db: db} }

// ApplyEvent 幂等应用一个事件：
//  1. INSERT IGNORE 写明细（event_id 唯一键保证重复消费不重复计）
//  2. 仅当是首次插入才更新聚合计数（upsert 原子自增/自减）
//
// 事务保证两步要么都成、要么都不成。
func (s *MySQLStore) ApplyEvent(ctx context.Context, e model.Event) error {
	start := time.Now()
	defer func() { metrics.MySQLApplyDuration.Observe(time.Since(start).Seconds()) }()

	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		res := tx.Exec(
			"INSERT IGNORE INTO like_log (event_id, user_id, obj_id, action, created_at) VALUES (?, ?, ?, ?, NOW())",
			e.EventID, e.UserID, e.ObjID, int64(e.Action),
		)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			// 事件已存在（重复投递/重试），幂等跳过，不再累加计数。
			return nil
		}
		return tx.Exec(
			"INSERT INTO like_count (obj_id, like_count, updated_at) VALUES (?, ?, NOW()) AS new "+
				"ON DUPLICATE KEY UPDATE like_count = like_count + new.like_count, updated_at = NOW()",
			e.ObjID, int64(e.Action),
		).Error
	})
}

// ListObjs 返回所有出现过事件的对象 ID，供对账遍历。
func (s *MySQLStore) ListObjs(ctx context.Context) ([]int64, error) {
	type row struct {
		ObjID int64 `gorm:"column:obj_id"`
	}
	rows := make([]row, 0)
	if err := s.db.WithContext(ctx).Raw("SELECT DISTINCT obj_id FROM like_log").Scan(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]int64, len(rows))
	for i, r := range rows {
		out[i] = r.ObjID
	}
	return out, nil
}

// LikedUsersByObj 返回某对象的净点赞用户列表（SUM(action)>0），供对账重建 Redis set。
func (s *MySQLStore) LikedUsersByObj(ctx context.Context, objID int64) ([]int64, error) {
	type row struct {
		UserID int64 `gorm:"column:user_id"`
	}
	rows := make([]row, 0)
	if err := s.db.WithContext(ctx).Raw(
		"SELECT user_id FROM like_log WHERE obj_id = ? GROUP BY user_id HAVING SUM(action) > 0",
		objID,
	).Scan(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]int64, len(rows))
	for i, r := range rows {
		out[i] = r.UserID
	}
	return out, nil
}
