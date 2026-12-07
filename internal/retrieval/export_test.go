package retrieval

import (
	"context"
	"errors"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5"
)

// QueryLimitRecorder captures SQL LIMIT arguments passed to vector and lexical queries
// during real Packer.RecallContext runs without mocking PostgreSQL execution.
type QueryLimitRecorder struct {
	mu        sync.Mutex
	VecLimits []int
	LexLimits []int
}

// Reset clears recorded per-channel query limits.
func (r *QueryLimitRecorder) Reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.VecLimits = nil
	r.LexLimits = nil
}

func (r *QueryLimitRecorder) recordVec(limit int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.VecLimits = append(r.VecLimits, limit)
}

func (r *QueryLimitRecorder) recordLex(limit int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.LexLimits = append(r.LexLimits, limit)
}

type recordingReadTx struct {
	recallReadTx
	rec *QueryLimitRecorder
}

func (tx *recordingReadTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	switch {
	case strings.Contains(sql, "m.embedding <=>") && len(args) >= 4:
		if limit, ok := args[3].(int); ok {
			tx.rec.recordVec(limit)
		}
	case strings.Contains(sql, "ts_rank_cd") && len(args) >= 3:
		if limit, ok := args[2].(int); ok {
			tx.rec.recordLex(limit)
		}
	case strings.Contains(sql, "0::float8 AS ts_rank") && len(args) >= 2:
		if limit, ok := args[1].(int); ok {
			tx.rec.recordLex(limit)
		}
	}
	return tx.recallReadTx.Query(ctx, sql, args...)
}

// AttachQueryLimitRecorder wraps p's read-only transaction opener to record per-channel
// SQL LIMIT parameters while still executing every query against the backing store.
func AttachQueryLimitRecorder(p *Packer) *QueryLimitRecorder {
	rec := &QueryLimitRecorder{}
	prev := p.beginReadOnly
	p.beginReadOnly = func(ctx context.Context) (recallReadTx, error) {
		var (
			tx  recallReadTx
			err error
		)
		if prev != nil {
			tx, err = prev(ctx)
		} else {
			if p.store == nil || p.store.ServingPool == nil {
				return nil, errors.New("serving pool not initialized")
			}
			tx, err = p.store.ServingPool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
		}
		if err != nil {
			return nil, err
		}
		return &recordingReadTx{recallReadTx: tx, rec: rec}, nil
	}
	return rec
}
