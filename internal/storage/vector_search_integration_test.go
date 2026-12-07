//go:build integration

package storage_test

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/nacfson/nacfson-memory/internal/config"
	"github.com/nacfson/nacfson-memory/internal/storage"
	"github.com/nacfson/nacfson-memory/internal/testutil"
)

func TestSearchVectorTopKDeterministicTieBoundaryIntegration(t *testing.T) {
	ctx := context.Background()
	store := testutil.OpenTestDB(t)

	if _, err := storage.CreateWorkspace(ctx, store.CurationPool, "tie-ws", storage.InheritNone); err != nil {
		t.Fatalf("create tie-ws: %v", err)
	}

	queryVec := make([]float32, config.RequiredEmbedDim)
	queryVec[0] = 1.0

	// Exact normalized vector so all 50 tied rows share identical halfvec cosine distance.
	tieVec := make([]float32, config.RequiredEmbedDim)
	tieVec[0] = 0.8
	tieVec[1] = 0.6

	t0 := time.Date(2026, 11, 1, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Hour)
	t2 := t0.Add(2 * time.Hour)

	tx, err := store.CurationPool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin seed tx: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	seedRow := func(id uuid.UUID, topic string, vec []float32, updatedAt time.Time) {
		t.Helper()
		if _, err := storage.CreateMemoryTx(ctx, tx, storage.CreateMemoryParams{
			MemoryID:         id,
			WorkspaceID:      "tie-ws",
			Durability:       storage.DurabilityDurable,
			TopicKey:         topic,
			CurationState:    storage.CurationCuratorVerified,
			SummaryStub:      "tie boundary test",
			Body:             "tie boundary body " + topic,
			TokenCount:       5,
			Embedding:        vec,
			EmbeddingSpaceID: "test:1536",
		}); err != nil {
			t.Fatalf("seed %s: %v", topic, err)
		}
		if _, err := tx.Exec(ctx, `UPDATE memory_manifest SET updated_at = $2 WHERE memory_id = $1`, id, updatedAt); err != nil {
			t.Fatalf("set updated_at %s: %v", topic, err)
		}
	}

	idFor := func(n int) uuid.UUID {
		return uuid.MustParse(fmt.Sprintf("00000000-0000-7000-8000-%012d", n))
	}

	// 5 closer rows (distance 0) at T0.
	for n := 1; n <= 5; n++ {
		seedRow(idFor(n), fmt.Sprintf("close-%03d", n), queryVec, t0)
	}

	// 50 tied rows inserted in ascending (updated_at, memory_id) order so heap scan order
	// is strictly inverted relative to canonical (distance ASC, updated_at DESC, memory_id DESC).
	for n := 101; n <= 125; n++ {
		seedRow(idFor(n), fmt.Sprintf("tie-t0-%03d", n), tieVec, t0)
	}
	for n := 201; n <= 215; n++ {
		seedRow(idFor(n), fmt.Sprintf("tie-t1-%03d", n), tieVec, t1)
	}
	for n := 301; n <= 310; n++ {
		seedRow(idFor(n), fmt.Sprintf("tie-t2-%03d", n), tieVec, t2)
	}

	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit seed tx: %v", err)
	}

	// Canonical top-20: close 5..1, all 10 T2 rows (310..301), top 5 T1 rows (215..211).
	wantTop20 := make([]uuid.UUID, 0, 20)
	for n := 5; n >= 1; n-- {
		wantTop20 = append(wantTop20, idFor(n))
	}
	for n := 310; n >= 301; n-- {
		wantTop20 = append(wantTop20, idFor(n))
	}
	for n := 215; n >= 211; n-- {
		wantTop20 = append(wantTop20, idFor(n))
	}

	extractIDs := func(hits []storage.VectorHit) []uuid.UUID {
		ids := make([]uuid.UUID, len(hits))
		for i, h := range hits {
			ids[i] = h.Memory.MemoryID
		}
		return ids
	}

	queryTopK := func(limit int, sessionSetup string) []uuid.UUID {
		t.Helper()
		rtx, err := store.ServingPool.BeginTx(ctx, pgxTxReadOnly())
		if err != nil {
			t.Fatalf("begin read-only tx: %v", err)
		}
		defer func() { _ = rtx.Rollback(ctx) }()

		if sessionSetup != "" {
			if _, err := rtx.Exec(ctx, sessionSetup); err != nil {
				t.Fatalf("setup planner %q: %v", sessionSetup, err)
			}
		}

		hits, err := storage.SearchVectorTopK(ctx, rtx, "tie-ws", storage.InheritNone, "test:1536", queryVec, limit)
		if err != nil {
			t.Fatalf("SearchVectorTopK(limit=%d, setup=%q): %v", limit, sessionSetup, err)
		}
		if err := rtx.Commit(ctx); err != nil {
			t.Fatalf("commit read-only tx: %v", err)
		}
		return extractIDs(hits)
	}

	// 1. Query 10 times repeatedly; every call must return exact canonical top-20 IDs in order.
	for iter := 0; iter < 10; iter++ {
		got := queryTopK(20, "")
		if !reflect.DeepEqual(got, wantTop20) {
			t.Fatalf("iter %d top-20 mismatch:\n got: %v\nwant: %v", iter, got, wantTop20)
		}
	}

	// 2. Forced Seq Scan vs forced Index Scan must yield the identical canonical top-20 subset & order.
	gotSeqScan := queryTopK(20, "SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off;")
	if !reflect.DeepEqual(gotSeqScan, wantTop20) {
		t.Fatalf("forced seqscan top-20 mismatch:\n got: %v\nwant: %v", gotSeqScan, wantTop20)
	}

	gotIndexScan := queryTopK(20, "SET LOCAL enable_seqscan = off;")
	if !reflect.DeepEqual(gotIndexScan, wantTop20) {
		t.Fatalf("forced indexscan top-20 mismatch:\n got: %v\nwant: %v", gotIndexScan, wantTop20)
	}

	// 3. Monotonicity: limit=20 must be an exact prefix of limit=55.
	gotAll55 := queryTopK(55, "")
	if len(gotAll55) != 55 {
		t.Fatalf("expected 55 hits for limit=55, got %d", len(gotAll55))
	}
	if !reflect.DeepEqual(gotAll55[:20], wantTop20) {
		t.Fatalf("monotonicity broken: limit=55 prefix %v != limit=20 %v", gotAll55[:20], wantTop20)
	}
}
