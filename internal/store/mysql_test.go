package store

import (
	"context"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"

	"like-system/internal/model"
)

func newMockStore(t *testing.T) (*MySQLStore, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	gdb, err := gorm.Open(mysql.New(mysql.Config{
		Conn:                      db,
		SkipInitializeWithVersion: true,
	}), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return NewMySQLStore(gdb), mock
}

// 验证幂等：同一 event_id 二次应用只落一条明细、只计一次聚合。
func TestApplyEventIdempotent(t *testing.T) {
	s, mock := newMockStore(t)
	ctx := context.Background()
	evt := model.Event{EventID: "e1", UserID: 1, ObjID: 1, Action: model.ActionLike}

	// 首次：INSERT IGNORE 影响 1 行 + upsert。
	mock.ExpectBegin()
	mock.ExpectExec(regexp.QuoteMeta("INSERT IGNORE INTO like_log")).WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec(regexp.QuoteMeta("INSERT INTO like_count")).WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	if err := s.ApplyEvent(ctx, evt); err != nil {
		t.Fatalf("first apply: %v", err)
	}

	// 重复：INSERT IGNORE 影响 0 行，跳过 upsert。
	mock.ExpectBegin()
	mock.ExpectExec(regexp.QuoteMeta("INSERT IGNORE INTO like_log")).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectCommit()

	if err := s.ApplyEvent(ctx, evt); err != nil {
		t.Fatalf("second apply: %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
