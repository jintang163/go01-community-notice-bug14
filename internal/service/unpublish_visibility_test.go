package service

import (
	"context"
	"sync"
	"testing"

	"go01-community-notice/internal/model"
	"go01-community-notice/internal/store"
)

type pausedDetailStore struct {
	store.Store
	noticeID string
	loaded   chan struct{}
	resume   chan struct{}
	once     sync.Once
}

func (s *pausedDetailStore) GetNotice(ctx context.Context, id string) (model.Notice, error) {
	n, err := s.Store.GetNotice(ctx, id)
	if err != nil || id != s.noticeID {
		return n, err
	}
	paused := false
	s.once.Do(func() {
		paused = true
		close(s.loaded)
	})
	if paused {
		select {
		case <-s.resume:
		case <-ctx.Done():
			return model.Notice{}, ctx.Err()
		}
	}
	return n, nil
}

func TestResidentDetailDoesNotCommitAfterConcurrentUnpublish(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	notice := env.createPublishedNotice(t, "临时下架通知")
	gate := &pausedDetailStore{
		Store:    env.store,
		noticeID: notice.ID,
		loaded:   make(chan struct{}),
		resume:   make(chan struct{}),
	}
	readService := NewReadService(gate, env.clock)

	type detailResult struct {
		notice model.Notice
		err    error
	}
	result := make(chan detailResult, 1)
	go func() {
		n, err := readService.ViewDetail(ctx, notice.ID, env.resident)
		result <- detailResult{notice: n, err: err}
	}()

	<-gate.loaded
	if _, err := env.svc.Notice.Unpublish(ctx, notice.ID, env.admin); err != nil {
		close(gate.resume)
		t.Fatalf("unpublish while resident detail is pending: %v", err)
	}
	close(gate.resume)

	detail := <-result
	if detail.err == nil {
		t.Fatalf("resident detail succeeded after notice was unpublished: status=%q", detail.notice.Status)
	}
	if _, err := env.store.GetReadRecord(ctx, env.resident.ID, notice.ID); !model.IsNotFound(err) {
		t.Fatalf("unpublished notice retained a resident read record: %v", err)
	}
}
