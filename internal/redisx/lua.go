// Package redisx 封装点赞热路径的 Redis 原子操作。
//
// 核心思想：点赞计数、去重集合、事件投递三者必须在同一条 Lua 脚本内原子完成，
// 否则会出现在"计数改了但集合没改"或"状态改了但事件丢了"的不一致。Redis 单线程
// 执行 Lua 脚本，天然满足原子性。
package redisx

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// Key 约定：计数用 string，去重用 set，事件用 stream。
func CountKey(objID int64) string { return fmt.Sprintf("like:count:%d", objID) }
func SetKey(objID int64) string   { return fmt.Sprintf("like:set:%d", objID) }

// EventsStream 点赞/取消事件流（充当 MQ）。
const EventsStream = "like:events"

// ConsumerGroup 消费者组名，供消费者与对账器共享。
const ConsumerGroup = "like-consumers"

// 点赞脚本：SADD 返回值天然判定首次，首次才 INCR 并 XADD 一条 +1 事件。
// KEYS[1]=count KEYS[2]=set KEYS[3]=stream
// ARGV[1]=userId ARGV[2]=objId ARGV[3]=eventId ARGV[4]=ts ARGV[5]=maxlen
var likeScript = redis.NewScript(`
local added = redis.call('SADD', KEYS[2], ARGV[1])
if added == 1 then
  redis.call('INCR', KEYS[1])
  redis.call('XADD', KEYS[3], 'MAXLEN', '~', tonumber(ARGV[5]), '*',
    'event_id', ARGV[3], 'user_id', ARGV[1], 'obj_id', ARGV[2],
    'action', '1', 'ts', ARGV[4])
  return 1
end
return 0
`)

// 取消脚本：SREM 成功才 DECR，兜底防负数，并 XADD 一条 -1 事件。
var unlikeScript = redis.NewScript(`
local removed = redis.call('SREM', KEYS[2], ARGV[1])
if removed == 1 then
  local c = redis.call('DECR', KEYS[1])
  if c < 0 then redis.call('SET', KEYS[1], 0) end
  redis.call('XADD', KEYS[3], 'MAXLEN', '~', tonumber(ARGV[5]), '*',
    'event_id', ARGV[3], 'user_id', ARGV[1], 'obj_id', ARGV[2],
    'action', '-1', 'ts', ARGV[4])
  return 1
end
return 0
`)

// 重建脚本：用 MySQL 明细重建 Redis 的 count 与 set，保证 count==SCARD 由构造成立。
// KEYS[1]=count KEYS[2]=set，ARGV[1..n]=userIDs（净点赞用户列表）。
var rebuildScript = redis.NewScript(`
redis.call('DEL', KEYS[2])
redis.call('SET', KEYS[1], tostring(#ARGV))
for i = 1, #ARGV do
  redis.call('SADD', KEYS[2], ARGV[i])
end
return #ARGV
`)

// LikeStore 是点赞热路径的唯一入口，所有计数/去重写操作都经过这里。
type LikeStore struct {
	rdb    *redis.Client
	maxlen int64
}

// NewLikeStore 构造 LikeStore。maxlen 为事件流上限（防无界增长）。
func NewLikeStore(rdb *redis.Client, maxlen int64) *LikeStore {
	return &LikeStore{rdb: rdb, maxlen: maxlen}
}

// Like 点赞，原子完成 SADD+INCR+XADD。返回是否真的新点了一次（false=已点过，幂等）。
func (s *LikeStore) Like(ctx context.Context, objID, userID int64, eventID string) (bool, error) {
	res, err := likeScript.Run(ctx, s.rdb,
		[]string{CountKey(objID), SetKey(objID), EventsStream},
		userID, objID, eventID, time.Now().UnixMilli(), s.maxlen).Int()
	if err != nil {
		return false, err
	}
	return res == 1, nil
}

// Unlike 取消点赞，原子完成 SREM+DECR+XADD。返回是否真的取消了一次。
func (s *LikeStore) Unlike(ctx context.Context, objID, userID int64, eventID string) (bool, error) {
	res, err := unlikeScript.Run(ctx, s.rdb,
		[]string{CountKey(objID), SetKey(objID), EventsStream},
		userID, objID, eventID, time.Now().UnixMilli(), s.maxlen).Int()
	if err != nil {
		return false, err
	}
	return res == 1, nil
}

// Rebuild 用净点赞用户列表重建 count 与 set（对账恢复 Redis 数据丢失时使用）。
func (s *LikeStore) Rebuild(ctx context.Context, objID int64, userIDs []int64) error {
	args := make([]interface{}, len(userIDs))
	for i, u := range userIDs {
		args[i] = u
	}
	return rebuildScript.Run(ctx, s.rdb,
		[]string{CountKey(objID), SetKey(objID)}, args...).Err()
}

// Count 读取计数（强一致实时值）。
func (s *LikeStore) Count(ctx context.Context, objID int64) (int64, error) {
	v, err := s.rdb.Get(ctx, CountKey(objID)).Int64()
	if err == redis.Nil {
		return 0, nil
	}
	return v, err
}

// Liked 判断某用户是否已点赞。
func (s *LikeStore) Liked(ctx context.Context, objID, userID int64) (bool, error) {
	return s.rdb.SIsMember(ctx, SetKey(objID), userID).Result()
}

// SetCard 返回去重集合大小，供压测断言 count == SCARD。
func (s *LikeStore) SetCard(ctx context.Context, objID int64) (int64, error) {
	return s.rdb.SCard(ctx, SetKey(objID)).Result()
}

// ConsumerBehind 判断消费者是否落后（存在未消费 lag 或未 ack 的 pending）。
// 对账器据此决定是否跳过——MySQL 落后是异步落库的常态，此时绝不能回滚 Redis。
func (s *LikeStore) ConsumerBehind(ctx context.Context) (bool, error) {
	groups, err := s.rdb.XInfoGroups(ctx, EventsStream).Result()
	if err != nil {
		if err == redis.Nil || strings.Contains(err.Error(), "no such key") {
			return false, nil // stream 不存在，无事件可落后
		}
		return true, err // 保守：查询失败视为可能落后，宁可跳过对账
	}
	for _, g := range groups {
		if g.Name == ConsumerGroup {
			return g.Lag > 0 || g.Pending > 0, nil
		}
	}
	return true, nil // 消费组不存在：事件无人消费，视为落后
}
