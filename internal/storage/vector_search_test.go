package storage

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

type recordedQuery struct {
	sql  string
	args []any
}

type fakeVectorDBTX struct {
	execs   []recordedQuery
	queries []recordedQuery
	rowsFn  func(sql string, args []any) ([]VectorHit, error)
}

func (f *fakeVectorDBTX) Exec(_ context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	f.execs = append(f.execs, recordedQuery{sql: sql, args: append([]any(nil), arguments...)})
	return pgconn.CommandTag{}, nil
}

func (f *fakeVectorDBTX) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	f.queries = append(f.queries, recordedQuery{sql: sql, args: append([]any(nil), args...)})
	var hits []VectorHit
	if f.rowsFn != nil {
		var err error
		hits, err = f.rowsFn(sql, args)
		if err != nil {
			return nil, err
		}
	}
	return &fakeVectorRows{hits: hits, idx: -1}, nil
}

func (f *fakeVectorDBTX) QueryRow(_ context.Context, _ string, _ ...any) pgx.Row {
	return fakeRowErr{err: pgx.ErrNoRows}
}

type fakeRowErr struct{ err error }

func (r fakeRowErr) Scan(...any) error { return r.err }

type fakeVectorRows struct {
	hits []VectorHit
	idx  int
}

func (r *fakeVectorRows) Close()                                       {}
func (r *fakeVectorRows) Err() error                                   { return nil }
func (r *fakeVectorRows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (r *fakeVectorRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (r *fakeVectorRows) Values() ([]any, error)                       { return nil, nil }
func (r *fakeVectorRows) RawValues() [][]byte                          { return nil }
func (r *fakeVectorRows) Conn() *pgx.Conn                              { return nil }
func (r *fakeVectorRows) TypeMap() *pgtype.Map                         { return nil }

func (r *fakeVectorRows) Next() bool {
	r.idx++
	return r.idx < len(r.hits)
}

func (r *fakeVectorRows) Scan(dest ...any) error {
	if r.idx < 0 || r.idx >= len(r.hits) {
		return fmt.Errorf("scan out of range: idx=%d", r.idx)
	}
	if len(dest) != 18 {
		return fmt.Errorf("unexpected scan dest count: got %d, want 18", len(dest))
	}
	h := r.hits[r.idx]
	*(dest[0].(*uuid.UUID)) = h.Memory.MemoryID
	*(dest[1].(*string)) = h.Memory.WorkspaceID
	*(dest[2].(*string)) = h.Memory.Durability
	*(dest[3].(*string)) = h.Memory.TopicKey
	*(dest[4].(*string)) = h.Memory.Status
	*(dest[5].(*string)) = h.Memory.CurationState
	*(dest[6].(*int)) = h.Memory.CurrentVersion
	*(dest[7].(*string)) = h.Memory.SummaryStub
	*(dest[8].(*string)) = h.Memory.Body
	*(dest[9].(*int)) = h.Memory.TokenCount
	*(dest[10].(*string)) = h.Memory.EmbeddingSpaceID
	*(dest[11].(**uuid.UUID)) = h.Memory.SupersedesMemoryID
	*(dest[12].(**uuid.UUID)) = h.Memory.SupersededByMemoryID
	*(dest[13].(*int)) = h.Memory.LastRevertedVersion
	*(dest[14].(*bool)) = h.Memory.PremiseDrifted
	*(dest[15].(*time.Time)) = h.Memory.CreatedAt
	*(dest[16].(*time.Time)) = h.Memory.UpdatedAt
	*(dest[17].(*float64)) = h.CosineDistance
	return nil
}

func TestSearchVectorTopKLimitPropagation(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	queryVec := []float32{0.1, 0.2, 0.3}

	cases := []struct {
		name           string
		workspaceID    string
		inheritGeneral string
		inputLimit     int
		wantLimit      int
		wantQueries    int
	}{
		{name: "zero defaults to 20", workspaceID: "proj", inheritGeneral: InheritNone, inputLimit: 0, wantLimit: 20, wantQueries: 1},
		{name: "negative defaults to 20", workspaceID: "proj", inheritGeneral: InheritNone, inputLimit: -3, wantLimit: 20, wantQueries: 1},
		{name: "limit 1", workspaceID: "proj", inheritGeneral: InheritNone, inputLimit: 1, wantLimit: 1, wantQueries: 1},
		{name: "limit 20", workspaceID: "proj", inheritGeneral: InheritNone, inputLimit: 20, wantLimit: 20, wantQueries: 1},
		{name: "limit 50", workspaceID: "proj", inheritGeneral: InheritNone, inputLimit: 50, wantLimit: 50, wantQueries: 1},
		{name: "limit 200 with general inheritance", workspaceID: "proj", inheritGeneral: InheritConstitutionAndDurable, inputLimit: 200, wantLimit: 200, wantQueries: 2},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := &fakeVectorDBTX{}
			_, err := SearchVectorTopK(ctx, db, tc.workspaceID, tc.inheritGeneral, "mock:1536", queryVec, tc.inputLimit)
			if err != nil {
				t.Fatalf("SearchVectorTopK failed: %v", err)
			}

			if len(db.execs) != 1 || !strings.Contains(db.execs[0].sql, "SET LOCAL hnsw.iterative_scan = relaxed_order") {
				t.Fatalf("expected relaxed_order SET LOCAL exec, got %+v", db.execs)
			}
			if len(db.queries) != tc.wantQueries {
				t.Fatalf("expected %d queries, got %d", tc.wantQueries, len(db.queries))
			}
			for qi, q := range db.queries {
				if len(q.args) != 4 {
					t.Fatalf("query[%d] expected 4 args, got %d", qi, len(q.args))
				}
				gotLimit, ok := q.args[3].(int)
				if !ok || gotLimit != tc.wantLimit {
					t.Fatalf("query[%d] LIMIT arg ($4) = %v, want %d", qi, q.args[3], tc.wantLimit)
				}
				normSQL := strings.Join(strings.Fields(q.sql), " ")
				const wantOrderBy = "ORDER BY m.embedding <=> $2 ASC, m.updated_at DESC, m.memory_id DESC"
				if !strings.Contains(normSQL, wantOrderBy) {
					t.Fatalf("query[%d] SQL missing deterministic tiebreak %q: %s", qi, wantOrderBy, normSQL)
				}
			}
			if tc.wantQueries == 2 {
				if db.queries[0].args[0] != tc.workspaceID || db.queries[1].args[0] != WorkspaceGeneral {
					t.Fatalf("expected project (%q) then general (%q) scopes, got %v, %v", tc.workspaceID, WorkspaceGeneral, db.queries[0].args[0], db.queries[1].args[0])
				}
			}
		})
	}
}

func TestSearchVectorTopKDeterministicTieOrder(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	tOld := time.Date(2026, 11, 1, 10, 0, 0, 0, time.UTC)
	tNew := time.Date(2026, 11, 2, 10, 0, 0, 0, time.UTC)

	idLow := uuid.MustParse("00000000-0000-7000-8000-000000000001")
	idMid := uuid.MustParse("00000000-0000-7000-8000-000000000002")
	idHigh := uuid.MustParse("00000000-0000-7000-8000-000000000003")
	idBestDist := uuid.MustParse("00000000-0000-7000-8000-000000000004")

	makeHit := func(id uuid.UUID, topic string, updatedAt time.Time, dist float64) VectorHit {
		return VectorHit{
			Memory: Memory{
				MemoryID:    id,
				WorkspaceID: "proj",
				Durability:  DurabilityDurable,
				TopicKey:    topic,
				Status:      StatusActive,
				UpdatedAt:   updatedAt,
			},
			CosineDistance: dist,
		}
	}

	hBest := makeHit(idBestDist, "best", tOld, 0.10)
	hTieNewHigh := makeHit(idHigh, "tie-new-high", tNew, 0.25)
	hTieNewLow := makeHit(idLow, "tie-new-low", tNew, 0.25)
	hTieOldMid := makeHit(idMid, "tie-old-mid", tOld, 0.25)

	permutations := [][]VectorHit{
		{hTieOldMid, hTieNewLow, hTieNewHigh, hBest},
		{hBest, hTieNewHigh, hTieNewLow, hTieOldMid},
		{hTieNewLow, hBest, hTieOldMid, hTieNewHigh},
	}
	wantOrder := []uuid.UUID{idBestDist, idHigh, idLow, idMid}

	for pi, perm := range permutations {
		db := &fakeVectorDBTX{
			rowsFn: func(string, []any) ([]VectorHit, error) {
				return append([]VectorHit(nil), perm...), nil
			},
		}
		got, err := SearchVectorTopK(ctx, db, "proj", InheritNone, "mock:1536", []float32{0.5}, 20)
		if err != nil {
			t.Fatalf("perm %d failed: %v", pi, err)
		}
		if len(got) != len(wantOrder) {
			t.Fatalf("perm %d len=%d, want %d", pi, len(got), len(wantOrder))
		}
		for i, wantID := range wantOrder {
			if got[i].Memory.MemoryID != wantID {
				t.Fatalf("perm %d pos %d = %s, want %s", pi, i, got[i].Memory.MemoryID, wantID)
			}
		}
	}
}

func TestSearchVectorTopKInterleavesGeneralByRelevance(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	now := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)

	idProj1 := uuid.MustParse("00000000-0000-7000-8000-000000000101")
	idProj2 := uuid.MustParse("00000000-0000-7000-8000-000000000102")
	idGenStrong := uuid.MustParse("00000000-0000-7000-8000-000000000201")
	idGenOverridden := uuid.MustParse("00000000-0000-7000-8000-000000000202")

	projHits := []VectorHit{
		{
			Memory: Memory{
				MemoryID: idProj1, WorkspaceID: "proj", Durability: DurabilityDurable,
				TopicKey: "shared-topic", Status: StatusActive, UpdatedAt: now,
			},
			CosineDistance: 0.60,
		},
		{
			Memory: Memory{
				MemoryID: idProj2, WorkspaceID: "proj", Durability: DurabilityDurable,
				TopicKey: "proj-other", Status: StatusActive, UpdatedAt: now,
			},
			CosineDistance: 0.70,
		},
	}
	genHits := []VectorHit{
		{
			Memory: Memory{
				MemoryID: idGenOverridden, WorkspaceID: WorkspaceGeneral, Durability: DurabilityDurable,
				TopicKey: "shared-topic", Status: StatusActive, UpdatedAt: now,
			},
			CosineDistance: 0.01,
		},
		{
			Memory: Memory{
				MemoryID: idGenStrong, WorkspaceID: WorkspaceGeneral, Durability: DurabilityDurable,
				TopicKey: "general-unique", Status: StatusActive, UpdatedAt: now,
			},
			CosineDistance: 0.02,
		},
	}

	db := &fakeVectorDBTX{
		rowsFn: func(_ string, args []any) ([]VectorHit, error) {
			wsID, _ := args[0].(string)
			if wsID == "proj" {
				return append([]VectorHit(nil), projHits...), nil
			}
			if wsID == WorkspaceGeneral {
				return append([]VectorHit(nil), genHits...), nil
			}
			return nil, nil
		},
	}

	got, err := SearchVectorTopK(ctx, db, "proj", InheritConstitutionAndDurable, "mock:1536", []float32{0.5}, 200)
	if err != nil {
		t.Fatalf("SearchVectorTopK failed: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("expected 3 hits (overridden general excluded), got %d: %+v", len(got), got)
	}
	for _, h := range got {
		if h.Memory.MemoryID == idGenOverridden {
			t.Fatalf("overridden general hit %s should be excluded", idGenOverridden)
		}
	}
	if got[0].Memory.MemoryID != idGenStrong {
		t.Fatalf("expected non-overridden general hit %s at index 0, got %s (dist=%v)", idGenStrong, got[0].Memory.MemoryID, got[0].CosineDistance)
	}
	if got[1].Memory.MemoryID != idProj1 || got[2].Memory.MemoryID != idProj2 {
		t.Fatalf("unexpected trailing project order: %s, %s", got[1].Memory.MemoryID, got[2].Memory.MemoryID)
	}
}
