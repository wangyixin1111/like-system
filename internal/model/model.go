// Package model 定义点赞领域的基础类型，供 service/store/consumer 共享，避免循环依赖。
package model

// Action 点赞动作：+1 点赞，-1 取消。
type Action int8

const (
	ActionLike   Action = 1
	ActionUnlike Action = -1
)

// Event 是一次点赞/取消操作的事件，落库时以 EventID 做幂等去重。
type Event struct {
	EventID string
	UserID  int64
	ObjID   int64
	Action  Action
}
