package reconcile

import (
	"context"
	"testing"
)

type fakeRedis struct {
	behind  bool
	counts  map[int64]int64
	rebuilt map[int64][]int64
}

func (f *fakeRedis) Count(_ context.Context, objID int64) (int64, error) {
	return f.counts[objID], nil
}

func (f *fakeRedis) Rebuild(_ context.Context, objID int64, userIDs []int64) error {
	f.rebuilt[objID] = append([]int64(nil), userIDs...)
	return nil
}

func (f *fakeRedis) ConsumerBehind(_ context.Context) (bool, error) {
	return f.behind, nil
}

type fakeData struct {
	objs  []int64
	users map[int64][]int64
}

func (f *fakeData) ListObjs(_ context.Context) ([]int64, error) { return f.objs, nil }

func (f *fakeData) LikedUsersByObj(_ context.Context, objID int64) ([]int64, error) {
	return f.users[objID], nil
}

// 复现 Bug1 的修复：消费者落后时（MySQL 落后是常态），绝不能回滚 Redis。
func TestOnceSkipsWhenConsumerBehind(t *testing.T) {
	r := &fakeRedis{behind: true, counts: map[int64]int64{1: 5}, rebuilt: map[int64][]int64{}}
	d := &fakeData{objs: []int64{1}, users: map[int64][]int64{1: {10, 20}}}
	rec := NewReconciler(d, r)

	if err := rec.once(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(r.rebuilt) != 0 {
		t.Fatalf("must not rebuild when consumer behind, rebuilt=%v", r.rebuilt)
	}
}

// 无积压且计数一致时不重建。
func TestOnceNoRebuildWhenEqual(t *testing.T) {
	r := &fakeRedis{counts: map[int64]int64{1: 2}, rebuilt: map[int64][]int64{}}
	d := &fakeData{objs: []int64{1}, users: map[int64][]int64{1: {10, 20}}}
	rec := NewReconciler(d, r)

	if err := rec.once(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(r.rebuilt) != 0 {
		t.Fatalf("must not rebuild when equal, rebuilt=%v", r.rebuilt)
	}
}

// 无积压且计数不一致（Redis 丢失）时，用 MySQL 明细重建。
func TestOnceRebuildsWhenDiverged(t *testing.T) {
	r := &fakeRedis{counts: map[int64]int64{1: 1}, rebuilt: map[int64][]int64{}}
	d := &fakeData{objs: []int64{1}, users: map[int64][]int64{1: {10, 20, 30}}}
	rec := NewReconciler(d, r)

	if err := rec.once(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := r.rebuilt[1]
	if len(got) != 3 {
		t.Fatalf("rebuilt users=%v want 3", got)
	}
}
