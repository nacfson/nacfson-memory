package search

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

	"github.com/nacfson/nacfson-memory/internal/storage"
)

type fakeLexDBTX struct {
	hitsFn func(wsID string, orFallback bool, limit int) []LexicalHit
}

func (f *fakeLexDBTX) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, nil
}

func (f *fakeLexDBTX) QueryRow(context.Context, string, ...any) pgx.Row {
	return fakeLexRowErr{err: pgx.ErrNoRows}
}

type fakeLexRowErr struct{ err error }

func (r fakeLexRowErr) Scan(...any) error { return r.err }

func (f *fakeLexDBTX) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	wsID, _ := args[0].(string)
	limit := 20
	if len(args) >= 3 {
		if l, ok := args[2].(int); ok {
			limit = l
		}
	} else if len(args) >= 2 {
		if l, ok := args[1].(int); ok {
			limit = l
		}
	}
	orFallback := strings.Contains(sql, "plainto_tsquery")
	var hits []LexicalHit
	if f.hitsFn != nil {
		hits = f.hitsFn(wsID, orFallback, limit)
	}
	return &fakeLexRows{hits: hits, idx: -1}, nil
}

type fakeLexRows struct {
	hits []LexicalHit
	idx  int
}

func (r *fakeLexRows) Close()                                       {}
func (r *fakeLexRows) Err() error                                   { return nil }
func (r *fakeLexRows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (r *fakeLexRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (r *fakeLexRows) Values() ([]any, error)                       { return nil, nil }
func (r *fakeLexRows) RawValues() [][]byte                          { return nil }
func (r *fakeLexRows) Conn() *pgx.Conn                              { return nil }
func (r *fakeLexRows) TypeMap() *pgtype.Map                         { return nil }

func (r *fakeLexRows) Next() bool {
	r.idx++
	return r.idx < len(r.hits)
}

func (r *fakeLexRows) Scan(dest ...any) error {
	if r.idx < 0 || r.idx >= len(r.hits) {
		return fmt.Errorf("scan out of range: idx=%d", r.idx)
	}
	if len(dest) != 20 {
		return fmt.Errorf("unexpected scan dest count: got %d, want 20", len(dest))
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
	*(dest[17].(*float64)) = h.TSRank
	*(dest[18].(*float64)) = h.TrgmSim
	*(dest[19].(*float64)) = h.Score
	return nil
}

func TestLexicalSearchInterleavesGeneralByRelevance(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	now := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)

	projHits := make([]LexicalHit, 0, 150)
	for i := 0; i < 150; i++ {
		id := uuid.MustParse(fmt.Sprintf("00000000-0000-7000-8000-%012d", i+1))
		projHits = append(projHits, LexicalHit{
			Memory: storage.Memory{
				MemoryID: id, WorkspaceID: "proj", Durability: storage.DurabilityDurable,
				TopicKey: fmt.Sprintf("proj-weak-%03d", i), Status: storage.StatusActive,
				CurationState: storage.CurationCuratorVerified, CurrentVersion: 1,
				SummaryStub: "weak project hit", Body: "weak body", UpdatedAt: now,
			},
			Score: 0.15 - float64(i)*0.0006,
		})
	}

	idGenStrong := uuid.MustParse("00000000-0000-7000-8000-000000000901")
	idGenOverridden := uuid.MustParse("00000000-0000-7000-8000-000000000902")
	genHits := []LexicalHit{
		{
			Memory: storage.Memory{
				MemoryID: idGenOverridden, WorkspaceID: storage.WorkspaceGeneral, Durability: storage.DurabilityDurable,
				TopicKey: "proj-weak-000", Status: storage.StatusActive,
				CurationState: storage.CurationCuratorVerified, CurrentVersion: 1,
				SummaryStub: "overridden general", Body: "overridden", UpdatedAt: now,
			},
			Score: 0.99,
		},
		{
			Memory: storage.Memory{
				MemoryID: idGenStrong, WorkspaceID: storage.WorkspaceGeneral, Durability: storage.DurabilityDurable,
				TopicKey: "general-strong", Status: storage.StatusActive,
				CurationState: storage.CurationCuratorVerified, CurrentVersion: 1,
				SummaryStub: "strong general", Body: "strong", UpdatedAt: now,
			},
			Score: 0.95,
		},
	}

	db := &fakeLexDBTX{
		hitsFn: func(wsID string, _ bool, limit int) []LexicalHit {
			var src []LexicalHit
			if wsID == "proj" {
				src = projHits
			} else if wsID == storage.WorkspaceGeneral {
				src = genHits
			}
			if limit < len(src) {
				src = src[:limit]
			}
			return append([]LexicalHit(nil), src...)
		},
	}

	lx := NewLexicalSearch()
	got, err := lx.Search(ctx, db, SearchParams{
		WorkspaceID:    "proj",
		InheritGeneral: storage.InheritConstitutionAndDurable,
		Query:          "deploy preference",
		Limit:          200,
	})
	if err != nil {
		t.Fatalf("Search failed: %v", err)
	}
	if len(got) != 151 {
		t.Fatalf("expected 151 hits (150 project + 1 non-overridden general), got %d", len(got))
	}
	for _, h := range got {
		if h.Memory.MemoryID == idGenOverridden {
			t.Fatalf("overridden general hit %s should be excluded", idGenOverridden)
		}
	}
	if got[0].Memory.MemoryID != idGenStrong {
		t.Fatalf("expected strong non-overridden general hit %s at index 0, got %s (score=%v)", idGenStrong, got[0].Memory.MemoryID, got[0].Score)
	}
}
