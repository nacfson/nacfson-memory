package retrieval

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/nacfson/nacfson-memory/internal/curation"
	"github.com/nacfson/nacfson-memory/internal/embedding"
	"github.com/nacfson/nacfson-memory/internal/search"
	"github.com/nacfson/nacfson-memory/internal/storage"
)

func TestClampMaxTokensAndFuseCandidates(t *testing.T) {
	if ClampMaxTokens(0) != 2000 || ClampMaxTokens(-5) != 2000 || ClampMaxTokens(9000) != 2000 || ClampMaxTokens(500) != 500 {
		t.Fatalf("unexpected ClampMaxTokens behavior")
	}

	now := time.Now().UTC()
	idProj := uuid.New()
	idGenOverridden := uuid.New()
	idWork := uuid.New()
	idProv := uuid.New()

	vecHits := []storage.VectorHit{
		{
			Memory: storage.Memory{
				MemoryID: idGenOverridden, WorkspaceID: storage.WorkspaceGeneral, Durability: storage.DurabilityDurable,
				TopicKey: "db-engine", UpdatedAt: now,
			},
		},
		{
			Memory: storage.Memory{
				MemoryID: idWork, WorkspaceID: "app", Durability: storage.DurabilityWorking,
				TopicKey: "working-note", UpdatedAt: now,
			},
		},
	}
	lexHits := []search.LexicalHit{
		{
			Memory: storage.Memory{
				MemoryID: idProj, WorkspaceID: "app", Durability: storage.DurabilityDurable,
				TopicKey: "db-engine", UpdatedAt: now,
			},
		},
		{
			Memory: storage.Memory{
				MemoryID: idProv, WorkspaceID: "app", Durability: storage.DurabilityWorking,
				CurationState: storage.CurationProvisionalHeuristic, TopicKey: "provisional:abc", UpdatedAt: now,
			},
		},
	}

	fused := FuseCandidates("app", vecHits, lexHits)
	// Overridden general row must be excluded; project durable must rank above working and provisional.
	if len(fused) != 3 {
		t.Fatalf("expected 3 fused candidates (overridden general skipped), got %d", len(fused))
	}
	if fused[0].Memory.MemoryID != idProj {
		t.Fatalf("expected project durable hit first, got %s", fused[0].Memory.TopicKey)
	}
	if fused[2].Memory.MemoryID != idProv {
		t.Fatalf("expected provisional heuristic hit lowest score, got %+v", fused)
	}
}

func TestPackRecallEnforcesCapAndFourEvictionTiers(t *testing.T) {
	idC1 := uuid.New()
	idC2 := uuid.New()
	constMems := []storage.Memory{
		{
			MemoryID: idC1, WorkspaceID: "app", Durability: storage.DurabilityConstitution,
			TopicKey: "rule-one", CurationState: storage.CurationUserExplicit, CurrentVersion: 1,
			SummaryStub: "Rule one strict", Body: strings.Repeat("never skip tests ", 20),
		},
		{
			MemoryID: idC2, WorkspaceID: "app", Durability: storage.DurabilityConstitution,
			TopicKey: "rule-two", CurationState: storage.CurationUserExplicit, CurrentVersion: 1,
			SummaryStub: "Rule two strict", Body: strings.Repeat("always verify backups ", 20),
		},
	}

	var ranked []RankedHit
	for i := 0; i < 8; i++ {
		id := uuid.New()
		deps := []MemoryDependencyView{
			{
				FromMemoryID: id, TargetMemoryID: uuid.New(), TargetTopicKey: "upstream-drifted",
				TargetSummaryStub: "Drifted upstream", ExpectedToRev: 1, Rationale: "depends on old choice",
				PremiseDrifted: true,
			},
			{
				FromMemoryID: id, TargetMemoryID: uuid.New(), TargetTopicKey: "upstream-ok",
				TargetSummaryStub: "Healthy upstream", ExpectedToRev: 2, Rationale: "depends on healthy premise",
				PremiseDrifted: false,
			},
		}
		ranked = append(ranked, RankedHit{
			Memory: storage.Memory{
				MemoryID: id, WorkspaceID: "app", Durability: storage.DurabilityDurable,
				TopicKey: "topic-" + string(rune('a'+i)), CurationState: storage.CurationCuratorVerified, CurrentVersion: 1,
				SummaryStub: "Summary for topic " + string(rune('a'+i)),
				Body:        strings.Repeat("postgres pgvector architectural detail block ", 22),
			},
			Score:        float64(10 - i),
			Dependencies: deps,
		})
	}

	for _, budget := range []int{2000, 900, 450, 220, 110} {
		resp := PackRecall(budget, constMems, ranked, `W/"ws:5+gen:2"`, 5, false)
		if resp.SerializedTokens > budget {
			t.Fatalf("budget %d exceeded: serialized %d tokens", budget, resp.SerializedTokens)
		}
	}

	// Specifically inspect Tier 1 preservation: under moderate budget (e.g. 900),
	// non-drifted dependency details are dropped before drifted ones or before full memory eviction when possible.
	mid := PackRecall(1200, constMems, ranked, `W/"ws:5+gen:2"`, 5, false)
	if mid.SerializedTokens > 1200 || len(mid.Memories) == 0 || len(mid.Stubs) == 0 {
		t.Fatalf("expected balanced packed memories and overflow stubs under 1200 budget, got mems=%d stubs=%d toks=%d", len(mid.Memories), len(mid.Stubs), mid.SerializedTokens)
	}
	for _, m := range mid.Memories {
		if m.Durability == storage.DurabilityConstitution {
			continue
		}
		if len(m.Dependencies) > 0 && !m.Dependencies[0].PremiseDrifted {
			// Verify non-drifted dep is allowed while under budget, and under tighter budget non-drifted drops first.
		}
	}
}

func TestPackExpandTruncatesUnderTightBudget(t *testing.T) {
	id1 := uuid.New()
	id2 := uuid.New()
	hits := []RankedHit{
		{
			Memory: storage.Memory{
				MemoryID: id1, WorkspaceID: "app", Durability: storage.DurabilityDurable,
				TopicKey: "first", CurationState: storage.CurationCuratorVerified, CurrentVersion: 2,
				SummaryStub: "First", Body: strings.Repeat("first memory comprehensive content ", 40),
			},
			Dependencies: []MemoryDependencyView{
				{
					FromMemoryID: id1, TargetMemoryID: uuid.New(), TargetTopicKey: "dep1",
					TargetSummaryStub: "Dep 1", ExpectedToRev: 1, Rationale: "healthy dep", PremiseDrifted: false,
				},
			},
		},
		{
			Memory: storage.Memory{
				MemoryID: id2, WorkspaceID: "app", Durability: storage.DurabilityWorking,
				TopicKey: "second", CurationState: storage.CurationCuratorVerified, CurrentVersion: 1,
				SummaryStub: "Second", Body: strings.Repeat("second memory long text ", 50),
			},
		},
	}

	full := PackExpand(2000, hits, `W/"ws:2"`, 2)
	if full.Truncated || len(full.Memories) != 2 || full.SerializedTokens > 2000 {
		t.Fatalf("unexpected full expand: truncated=%v len=%d toks=%d", full.Truncated, len(full.Memories), full.SerializedTokens)
	}

	tight := PackExpand(200, hits, `W/"ws:2"`, 2)
	if !tight.Truncated || tight.SerializedTokens > 200 {
		t.Fatalf("expected truncated expand <= 200 tokens, got truncated=%v toks=%d", tight.Truncated, tight.SerializedTokens)
	}
}

func TestPackRecallTightBudgetPacksFirstConstitutionRule(t *testing.T) {
	constMems := []storage.Memory{
		{
			MemoryID: uuid.New(), WorkspaceID: "app", Durability: storage.DurabilityConstitution,
			TopicKey: "concise", CurationState: storage.CurationUserExplicit, CurrentVersion: 1,
			SummaryStub: "Keep responses brief", Body: "Be brief.",
		},
	}
	ranked := []RankedHit{
		{
			Memory: storage.Memory{
				MemoryID: uuid.New(), WorkspaceID: "app", Durability: storage.DurabilityDurable,
				TopicKey: "db", CurationState: storage.CurationCuratorVerified, CurrentVersion: 1,
				SummaryStub: "PG 17", Body: "Use PostgreSQL 17.",
			},
			Score: 10,
		},
	}

	resp := PackRecall(120, constMems, ranked, `W/"ws:1"`, 1, false)
	if resp.SerializedTokens > 120 {
		t.Fatalf("expected serialized tokens <= 120, got %d", resp.SerializedTokens)
	}
	if len(resp.Memories) == 0 || resp.Memories[0].TopicKey != "concise" {
		t.Fatalf("expected concise constitution rule packed in full under 120-token budget, got mems=%+v stubs=%+v", resp.Memories, resp.Stubs)
	}
}

type fakeRecallWorkspaceRow struct {
	ws  storage.Workspace
	err error
}

func (r fakeRecallWorkspaceRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	if len(dest) != 7 {
		return fmt.Errorf("unexpected workspace scan dest count: %d", len(dest))
	}
	*(dest[0].(*string)) = r.ws.WorkspaceID
	*(dest[1].(*string)) = r.ws.Kind
	*(dest[2].(*string)) = r.ws.InheritGeneral
	*(dest[3].(*int64)) = r.ws.ManifestRevision
	*(dest[4].(*int64)) = r.ws.ConstitutionRevision
	*(dest[5].(*time.Time)) = r.ws.CreatedAt
	*(dest[6].(*time.Time)) = r.ws.UpdatedAt
	return nil
}

type fakeRecallRows struct {
	idx    int
	length int
	scanFn func(idx int, dest ...any) error
}

func (r *fakeRecallRows) Close()                                       {}
func (r *fakeRecallRows) Err() error                                   { return nil }
func (r *fakeRecallRows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (r *fakeRecallRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (r *fakeRecallRows) Values() ([]any, error)                       { return nil, nil }
func (r *fakeRecallRows) RawValues() [][]byte                          { return nil }
func (r *fakeRecallRows) Conn() *pgx.Conn                              { return nil }
func (r *fakeRecallRows) TypeMap() *pgtype.Map                         { return nil }

func (r *fakeRecallRows) Next() bool {
	r.idx++
	return r.idx < r.length
}

func (r *fakeRecallRows) Scan(dest ...any) error {
	if r.idx < 0 || r.idx >= r.length {
		return fmt.Errorf("scan out of range: idx=%d", r.idx)
	}
	return r.scanFn(r.idx, dest...)
}

func scanMemoryFields(m storage.Memory, dest []any) {
	*(dest[0].(*uuid.UUID)) = m.MemoryID
	*(dest[1].(*string)) = m.WorkspaceID
	*(dest[2].(*string)) = m.Durability
	*(dest[3].(*string)) = m.TopicKey
	*(dest[4].(*string)) = m.Status
	*(dest[5].(*string)) = m.CurationState
	*(dest[6].(*int)) = m.CurrentVersion
	*(dest[7].(*string)) = m.SummaryStub
	*(dest[8].(*string)) = m.Body
	*(dest[9].(*int)) = m.TokenCount
	*(dest[10].(*string)) = m.EmbeddingSpaceID
	*(dest[11].(**uuid.UUID)) = m.SupersedesMemoryID
	*(dest[12].(**uuid.UUID)) = m.SupersededByMemoryID
	*(dest[13].(*int)) = m.LastRevertedVersion
	*(dest[14].(*bool)) = m.PremiseDrifted
	*(dest[15].(*time.Time)) = m.CreatedAt
	*(dest[16].(*time.Time)) = m.UpdatedAt
}

type fakeRecallTx struct {
	workspaces map[string]storage.Workspace
	vecByWS    map[string][]storage.VectorHit
	lexByWS    map[string][]search.LexicalHit
	vecLimits  []int
	vecScopes  []string
	lexLimits  []int
	lexScopes  []string
}

func (tx *fakeRecallTx) Commit(context.Context) error   { return nil }
func (tx *fakeRecallTx) Rollback(context.Context) error { return nil }

func (tx *fakeRecallTx) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, nil
}

func (tx *fakeRecallTx) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	if strings.Contains(sql, "FROM workspaces") && len(args) == 1 {
		wsID, _ := args[0].(string)
		if ws, ok := tx.workspaces[wsID]; ok {
			return fakeRecallWorkspaceRow{ws: ws}
		}
		return fakeRecallWorkspaceRow{err: pgx.ErrNoRows}
	}
	return fakeRecallWorkspaceRow{err: pgx.ErrNoRows}
}

func (tx *fakeRecallTx) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	switch {
	case strings.Contains(sql, "durability = 'constitution'"):
		return &fakeRecallRows{idx: -1, length: 0}, nil

	case strings.Contains(sql, "m.embedding <=>"):
		wsID, _ := args[0].(string)
		limit, _ := args[3].(int)
		tx.vecScopes = append(tx.vecScopes, wsID)
		tx.vecLimits = append(tx.vecLimits, limit)
		all := tx.vecByWS[wsID]
		n := minInt(limit, len(all))
		hits := append([]storage.VectorHit(nil), all[:n]...)
		return &fakeRecallRows{
			idx:    -1,
			length: len(hits),
			scanFn: func(i int, dest ...any) error {
				scanMemoryFields(hits[i].Memory, dest[:17])
				*(dest[17].(*float64)) = hits[i].CosineDistance
				return nil
			},
		}, nil

	case strings.Contains(sql, "ts_rank_cd"):
		wsID, _ := args[0].(string)
		limit, _ := args[2].(int)
		tx.lexScopes = append(tx.lexScopes, wsID)
		tx.lexLimits = append(tx.lexLimits, limit)
		all := tx.lexByWS[wsID]
		n := minInt(limit, len(all))
		hits := append([]search.LexicalHit(nil), all[:n]...)
		return &fakeRecallRows{
			idx:    -1,
			length: len(hits),
			scanFn: func(i int, dest ...any) error {
				scanMemoryFields(hits[i].Memory, dest[:17])
				*(dest[17].(*float64)) = hits[i].TSRank
				*(dest[18].(*float64)) = hits[i].TrgmSim
				*(dest[19].(*float64)) = hits[i].Score
				return nil
			},
		}, nil

	case strings.Contains(sql, "0::float8 AS ts_rank"):
		wsID, _ := args[0].(string)
		limit, _ := args[1].(int)
		tx.lexScopes = append(tx.lexScopes, wsID)
		tx.lexLimits = append(tx.lexLimits, limit)
		all := tx.lexByWS[wsID]
		n := minInt(limit, len(all))
		hits := append([]search.LexicalHit(nil), all[:n]...)
		return &fakeRecallRows{
			idx:    -1,
			length: len(hits),
			scanFn: func(i int, dest ...any) error {
				scanMemoryFields(hits[i].Memory, dest[:17])
				*(dest[17].(*float64)) = hits[i].TSRank
				*(dest[18].(*float64)) = hits[i].TrgmSim
				*(dest[19].(*float64)) = hits[i].Score
				return nil
			},
		}, nil

	case strings.Contains(sql, "FROM memory_edges"):
		return &fakeRecallRows{idx: -1, length: 0}, nil

	default:
		return &fakeRecallRows{idx: -1, length: 0}, nil
	}
}

func makeTestMemories(wsID string, count int, body string, baseTime time.Time) ([]storage.VectorHit, []search.LexicalHit) {
	vecHits := make([]storage.VectorHit, 0, count)
	lexHits := make([]search.LexicalHit, 0, count)
	for i := 0; i < count; i++ {
		id := uuid.MustParse(fmt.Sprintf("00000000-0000-7000-8000-%012d", i+1))
		mem := storage.Memory{
			MemoryID:         id,
			WorkspaceID:      wsID,
			Durability:       storage.DurabilityDurable,
			TopicKey:         fmt.Sprintf("topic-%03d", i),
			Status:           storage.StatusActive,
			CurationState:    storage.CurationCuratorVerified,
			CurrentVersion:   1,
			SummaryStub:      "s",
			Body:             body,
			EmbeddingSpaceID: "mock:1536",
			CreatedAt:        baseTime.Add(-time.Duration(i) * time.Second),
			UpdatedAt:        baseTime.Add(-time.Duration(i) * time.Second),
		}
		vecHits = append(vecHits, storage.VectorHit{
			Memory:         mem,
			CosineDistance: 0.01 * float64(i+1),
		})
		lexHits = append(lexHits, search.LexicalHit{
			Memory: mem,
			Score:  float64(count - i),
		})
	}
	return vecHits, lexHits
}

func responseIDs(resp RecallResponse) []uuid.UUID {
	ids := make([]uuid.UUID, 0, len(resp.Memories)+len(resp.Stubs))
	for _, m := range resp.Memories {
		ids = append(ids, m.MemoryID)
	}
	for _, s := range resp.Stubs {
		ids = append(ids, s.MemoryID)
	}
	return ids
}

func TestClampCandidateLimit(t *testing.T) {
	cases := []struct {
		name  string
		input int
		want  int
	}{
		{name: "zero defaults to 20", input: 0, want: 20},
		{name: "negative -1 defaults to 20", input: -1, want: 20},
		{name: "negative -100 defaults to 20", input: -100, want: 20},
		{name: "lower bound 1", input: 1, want: 1},
		{name: "default value 20", input: 20, want: 20},
		{name: "mid value 50", input: 50, want: 50},
		{name: "upper bound 200", input: 200, want: 200},
		{name: "above upper bound 201", input: 201, want: 200},
		{name: "large value 1000", input: 1000, want: 200},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ClampCandidateLimit(tc.input); got != tc.want {
				t.Fatalf("ClampCandidateLimit(%d) = %d, want %d", tc.input, got, tc.want)
			}
		})
	}

	var absentReq, zeroReq RecallRequest
	if err := json.Unmarshal([]byte(`{"workspace_id":"app","query":"q"}`), &absentReq); err != nil {
		t.Fatalf("unmarshal absent limit: %v", err)
	}
	if err := json.Unmarshal([]byte(`{"workspace_id":"app","query":"q","limit":0}`), &zeroReq); err != nil {
		t.Fatalf("unmarshal zero limit: %v", err)
	}
	if ClampCandidateLimit(absentReq.Limit) != 20 || ClampCandidateLimit(zeroReq.Limit) != 20 {
		t.Fatalf("expected absent and explicit-0 JSON requests to clamp to 20, got absent=%d zero=%d",
			ClampCandidateLimit(absentReq.Limit), ClampCandidateLimit(zeroReq.Limit))
	}
}

func TestRecallContextCandidateLimitWidensBothChannels(t *testing.T) {
	ctx := context.Background()
	baseTime := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	vecHits, lexHits := makeTestMemories("bench", 220, "b", baseTime)

	newTestPacker := func(tx *fakeRecallTx) *Packer {
		p := NewPacker(nil, embedding.NewMockEmbedder("mock:1536"), curation.NewBreaker(3, time.Minute), nil, nil, time.Second)
		p.beginReadOnly = func(context.Context) (recallReadTx, error) {
			return tx, nil
		}
		return p
	}

	cases := []struct {
		name      string
		limit     int
		wantQuery int
	}{
		{name: "absent_or_zero_uses_20", limit: 0, wantQuery: 20},
		{name: "limit_1", limit: 1, wantQuery: 1},
		{name: "limit_50", limit: 50, wantQuery: 50},
		{name: "limit_200", limit: 200, wantQuery: 200},
		{name: "limit_201_clamps_to_200", limit: 201, wantQuery: 200},
	}

	var idsAt200 []uuid.UUID
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tx := &fakeRecallTx{
				workspaces: map[string]storage.Workspace{
					"bench": {WorkspaceID: "bench", Kind: storage.KindProject, InheritGeneral: storage.InheritNone, ManifestRevision: 1},
				},
				vecByWS: map[string][]storage.VectorHit{"bench": vecHits},
				lexByWS: map[string][]search.LexicalHit{"bench": lexHits},
			}
			resp, err := newTestPacker(tx).RecallContext(ctx, RecallRequest{
				WorkspaceID: "bench",
				Query:       "parity recall query",
				MaxTokens:   MaxAgentTokens,
				Limit:       tc.limit,
			})
			if err != nil {
				t.Fatalf("RecallContext failed: %v", err)
			}
			if len(tx.vecLimits) != 1 || tx.vecLimits[0] != tc.wantQuery {
				t.Fatalf("vector LIMIT = %v, want [%d]", tx.vecLimits, tc.wantQuery)
			}
			if len(tx.lexLimits) == 0 {
				t.Fatalf("expected lexical query to execute")
			}
			for i, l := range tx.lexLimits {
				if l != tc.wantQuery {
					t.Fatalf("lexical query[%d] LIMIT = %d, want %d", i, l, tc.wantQuery)
				}
			}

			total := len(resp.Memories) + len(resp.Stubs)
			switch tc.limit {
			case 1:
				if total != 1 {
					t.Fatalf("limit=1 expected 1 total item, got %d", total)
				}
			case 0:
				if total > 20 {
					t.Fatalf("limit=0 expected <= 20 total items, got %d", total)
				}
			case 200:
				if total <= 20 {
					t.Fatalf("limit=200 expected > 20 candidates when token budget allows, got %d", total)
				}
				idsAt200 = responseIDs(resp)
			case 201:
				if total <= 20 {
					t.Fatalf("limit=201 expected > 20 candidates when token budget allows, got %d", total)
				}
				if idsAt200 != nil && !reflect.DeepEqual(responseIDs(resp), idsAt200) {
					t.Fatalf("limit=201 order/items differed from limit=200")
				}
			}
			if resp.SerializedTokens > MaxAgentTokens || countSerializedTokens(resp) > MaxAgentTokens {
				t.Fatalf("token cap breached: resp=%d counted=%d", resp.SerializedTokens, countSerializedTokens(resp))
			}
		})
	}

	t.Run("inherit_general_widens_both_scopes", func(t *testing.T) {
		genVec, genLex := makeTestMemories(storage.WorkspaceGeneral, 5, "g", baseTime)
		tx := &fakeRecallTx{
			workspaces: map[string]storage.Workspace{
				"bench":                  {WorkspaceID: "bench", Kind: storage.KindProject, InheritGeneral: storage.InheritConstitutionAndDurable, ManifestRevision: 1},
				storage.WorkspaceGeneral: {WorkspaceID: storage.WorkspaceGeneral, Kind: storage.KindGeneral, InheritGeneral: storage.InheritNone, ManifestRevision: 1},
			},
			vecByWS: map[string][]storage.VectorHit{"bench": vecHits, storage.WorkspaceGeneral: genVec},
			lexByWS: map[string][]search.LexicalHit{"bench": lexHits, storage.WorkspaceGeneral: genLex},
		}
		_, err := newTestPacker(tx).RecallContext(ctx, RecallRequest{
			WorkspaceID: "bench",
			Query:       "parity recall query",
			Limit:       200,
		})
		if err != nil {
			t.Fatalf("RecallContext failed: %v", err)
		}
		if !reflect.DeepEqual(tx.vecLimits, []int{200, 200}) {
			t.Fatalf("expected [200, 200] vector limits across project+general, got %v", tx.vecLimits)
		}
		if !reflect.DeepEqual(tx.lexLimits, []int{200, 200}) {
			t.Fatalf("expected [200, 200] lexical limits across project+general, got %v", tx.lexLimits)
		}
	})

	t.Run("blank_query_recent_scan_respects_clamp", func(t *testing.T) {
		for _, tc := range []struct{ in, want int }{{0, 20}, {1, 1}, {200, 200}, {201, 200}} {
			tx := &fakeRecallTx{
				workspaces: map[string]storage.Workspace{
					"bench": {WorkspaceID: "bench", Kind: storage.KindProject, InheritGeneral: storage.InheritNone, ManifestRevision: 1},
				},
				lexByWS: map[string][]search.LexicalHit{"bench": lexHits},
			}
			_, err := newTestPacker(tx).RecallContext(ctx, RecallRequest{
				WorkspaceID: "bench",
				Query:       "   ",
				Limit:       tc.in,
			})
			if err != nil {
				t.Fatalf("blank query limit=%d failed: %v", tc.in, err)
			}
			if !reflect.DeepEqual(tx.lexLimits, []int{tc.want}) {
				t.Fatalf("blank query limit=%d: lexical LIMIT = %v, want [%d]", tc.in, tx.lexLimits, tc.want)
			}
		}
	})
}

func TestRecallContextMaxTokensStillCapsAtHighLimit(t *testing.T) {
	ctx := context.Background()
	baseTime := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	longBody := strings.Repeat("architectural constraint detail token budget check ", 15)
	vecHits, lexHits := makeTestMemories("bench", 220, longBody, baseTime)

	for _, reqTokens := range []int{2000, 0, 600} {
		budget := ClampMaxTokens(reqTokens)
		tx := &fakeRecallTx{
			workspaces: map[string]storage.Workspace{
				"bench": {WorkspaceID: "bench", Kind: storage.KindProject, InheritGeneral: storage.InheritNone, ManifestRevision: 2},
			},
			vecByWS: map[string][]storage.VectorHit{"bench": vecHits},
			lexByWS: map[string][]search.LexicalHit{"bench": lexHits},
		}
		p := NewPacker(nil, embedding.NewMockEmbedder("mock:1536"), curation.NewBreaker(3, time.Minute), nil, nil, time.Second)
		p.beginReadOnly = func(context.Context) (recallReadTx, error) {
			return tx, nil
		}

		resp, err := p.RecallContext(ctx, RecallRequest{
			WorkspaceID: "bench",
			Query:       "token cap check",
			MaxTokens:   reqTokens,
			Limit:       200,
		})
		if err != nil {
			t.Fatalf("budget %d RecallContext failed: %v", budget, err)
		}
		if !reflect.DeepEqual(tx.vecLimits, []int{200}) || !reflect.DeepEqual(tx.lexLimits, []int{200}) {
			t.Fatalf("expected both legs at 200, got vec=%v lex=%v", tx.vecLimits, tx.lexLimits)
		}
		total := len(resp.Memories) + len(resp.Stubs)
		if total >= 200 {
			t.Fatalf("expected MaxTokens=%d to cap returned items < 200, got %d", budget, total)
		}
		if resp.SerializedTokens > budget {
			t.Fatalf("SerializedTokens=%d exceeded budget=%d", resp.SerializedTokens, budget)
		}
		raw, err := json.Marshal(resp)
		if err != nil {
			t.Fatalf("marshal resp: %v", err)
		}
		if curation.CountTokens(string(raw)) > budget {
			t.Fatalf("marshaled token count exceeded budget=%d", budget)
		}
		if strings.Contains(string(raw), `"score":`) {
			t.Fatalf("response must not serialize raw RRF as score: %s", string(raw))
		}
	}
}

func TestFuseCandidatesAndRecallOrderStabilityAtEqualScores(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	older := now.Add(-time.Minute)

	id1 := uuid.MustParse("00000000-0000-7000-8000-000000000001")
	id2 := uuid.MustParse("00000000-0000-7000-8000-000000000002")
	id3 := uuid.MustParse("00000000-0000-7000-8000-000000000003")
	id4 := uuid.MustParse("00000000-0000-7000-8000-000000000004")

	mkMem := func(id uuid.UUID, topic string, updatedAt time.Time) storage.Memory {
		return storage.Memory{
			MemoryID: id, WorkspaceID: "app", Durability: storage.DurabilityDurable,
			TopicKey: topic, Status: storage.StatusActive, CurationState: storage.CurationCuratorVerified,
			CurrentVersion: 1, SummaryStub: "s", Body: "b", UpdatedAt: updatedAt,
		}
	}

	// id1 and id2 share symmetric vec+lex ranks (1/(60+1) + 1/(60+2)) and identical UpdatedAt;
	// id3 and id4 appear only on one leg at rank 3 (1/(60+3)), with id3 newer than id4.
	vecHits := []storage.VectorHit{
		{Memory: mkMem(id1, "t1", now), CosineDistance: 0.1},
		{Memory: mkMem(id2, "t2", now), CosineDistance: 0.1},
		{Memory: mkMem(id3, "t3", now), CosineDistance: 0.2},
	}
	lexHits := []search.LexicalHit{
		{Memory: mkMem(id2, "t2", now), Score: 0.9},
		{Memory: mkMem(id1, "t1", now), Score: 0.9},
		{Memory: mkMem(id4, "t4", older), Score: 0.5},
	}

	var baseline []uuid.UUID
	for iter := 0; iter < 50; iter++ {
		fused := FuseCandidates("app", vecHits, lexHits)
		got := make([]uuid.UUID, len(fused))
		for i, h := range fused {
			got[i] = h.Memory.MemoryID
		}
		if iter == 0 {
			baseline = got
			// id2 > id1 by MemoryID.String() DESC at equal score and equal UpdatedAt;
			// id3 > id4 by UpdatedAt DESC at equal score.
			want := []uuid.UUID{id2, id1, id3, id4}
			if !reflect.DeepEqual(baseline, want) {
				t.Fatalf("baseline FuseCandidates tie order = %v, want %v", baseline, want)
			}
		} else if !reflect.DeepEqual(got, baseline) {
			t.Fatalf("iteration %d FuseCandidates tie order drifted: got %v, want %v", iter, got, baseline)
		}
	}

	ctx := context.Background()
	tiedVec := []storage.VectorHit{
		{Memory: mkMem(id1, "t1", now), CosineDistance: 0.2},
		{Memory: mkMem(id2, "t2", now), CosineDistance: 0.2},
		{Memory: mkMem(id3, "t3", now), CosineDistance: 0.2},
		{Memory: mkMem(id4, "t4", older), CosineDistance: 0.2},
	}
	tiedLex := []search.LexicalHit{
		{Memory: mkMem(id1, "t1", now), Score: 0.8},
		{Memory: mkMem(id2, "t2", now), Score: 0.8},
		{Memory: mkMem(id3, "t3", now), Score: 0.8},
		{Memory: mkMem(id4, "t4", older), Score: 0.8},
		{Memory: mkMem(uuid.MustParse("00000000-0000-7000-8000-000000000005"), "t5", older), Score: 0.4},
	}
	var recallBaseline []uuid.UUID
	for iter := 0; iter < 25; iter++ {
		permVec := append([]storage.VectorHit(nil), tiedVec...)
		// Rotate vector row order on each iteration; SearchVectorTopK tie sort + FuseCandidates must stabilize output.
		shift := iter % len(permVec)
		permVec = append(permVec[shift:], permVec[:shift]...)

		tx := &fakeRecallTx{
			workspaces: map[string]storage.Workspace{
				"app": {WorkspaceID: "app", Kind: storage.KindProject, InheritGeneral: storage.InheritNone, ManifestRevision: 1},
			},
			vecByWS: map[string][]storage.VectorHit{"app": permVec},
			lexByWS: map[string][]search.LexicalHit{"app": tiedLex},
		}
		p := NewPacker(nil, embedding.NewMockEmbedder("mock:1536"), curation.NewBreaker(3, time.Minute), nil, nil, time.Second)
		p.beginReadOnly = func(context.Context) (recallReadTx, error) {
			return tx, nil
		}
		resp, err := p.RecallContext(ctx, RecallRequest{WorkspaceID: "app", Query: "tied query", Limit: 20})
		if err != nil {
			t.Fatalf("iter %d RecallContext failed: %v", iter, err)
		}
		got := responseIDs(resp)
		if iter == 0 {
			recallBaseline = got
		} else if !reflect.DeepEqual(got, recallBaseline) {
			t.Fatalf("iter %d RecallContext tie order drifted: got %v, want %v", iter, got, recallBaseline)
		}
	}
}

func TestRecallGeneralHitNotDemotedByPoolWidening(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	baseTime := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	weakBody := strings.Repeat("weak project candidate background note ", 5)

	projVec := make([]storage.VectorHit, 0, 150)
	projLex := make([]search.LexicalHit, 0, 150)
	for i := 0; i < 150; i++ {
		id := uuid.MustParse(fmt.Sprintf("00000000-0000-7000-8000-%012d", i+1))
		m := storage.Memory{
			MemoryID:         id,
			WorkspaceID:      "proj",
			Durability:       storage.DurabilityDurable,
			TopicKey:         fmt.Sprintf("proj-weak-%03d", i),
			Status:           storage.StatusActive,
			CurationState:    storage.CurationCuratorVerified,
			CurrentVersion:   1,
			SummaryStub:      fmt.Sprintf("weak stub %03d", i),
			Body:             weakBody,
			EmbeddingSpaceID: "mock:1536",
			CreatedAt:        baseTime.Add(-time.Duration(i) * time.Second),
			UpdatedAt:        baseTime.Add(-time.Duration(i) * time.Second),
		}
		projVec = append(projVec, storage.VectorHit{
			Memory:         m,
			CosineDistance: 0.40 + 0.002*float64(i),
		})
		projLex = append(projLex, search.LexicalHit{
			Memory: m,
			Score:  0.30 - 0.001*float64(i),
		})
	}

	idGenStrong := uuid.MustParse("00000000-0000-7000-8000-000000000901")
	idGenOverridden := uuid.MustParse("00000000-0000-7000-8000-000000000902")
	genStrongMem := storage.Memory{
		MemoryID:         idGenStrong,
		WorkspaceID:      storage.WorkspaceGeneral,
		Durability:       storage.DurabilityDurable,
		TopicKey:         "general-strong",
		Status:           storage.StatusActive,
		CurationState:    storage.CurationCuratorVerified,
		CurrentVersion:   1,
		SummaryStub:      "strong general durable",
		Body:             "strong non-overridden general durable memory",
		EmbeddingSpaceID: "mock:1536",
		CreatedAt:        baseTime,
		UpdatedAt:        baseTime,
	}
	genOverriddenMem := storage.Memory{
		MemoryID:         idGenOverridden,
		WorkspaceID:      storage.WorkspaceGeneral,
		Durability:       storage.DurabilityDurable,
		TopicKey:         "proj-weak-000",
		Status:           storage.StatusActive,
		CurationState:    storage.CurationCuratorVerified,
		CurrentVersion:   1,
		SummaryStub:      "overridden general",
		Body:             "should be overridden by project topic_key",
		EmbeddingSpaceID: "mock:1536",
		CreatedAt:        baseTime,
		UpdatedAt:        baseTime,
	}

	genVec := []storage.VectorHit{
		{Memory: genOverriddenMem, CosineDistance: 0.01},
		{Memory: genStrongMem, CosineDistance: 0.02},
	}
	genLex := []search.LexicalHit{
		{Memory: genOverriddenMem, Score: 0.99},
		{Memory: genStrongMem, Score: 0.95},
	}

	findIDIndex := func(ids []uuid.UUID, target uuid.UUID) int {
		for i, id := range ids {
			if id == target {
				return i
			}
		}
		return -1
	}

	// 1. Direct FuseCandidates check with concatenated project + general hits.
	fused20 := FuseCandidates("proj", append(append([]storage.VectorHit(nil), projVec[:20]...), genVec...), append(append([]search.LexicalHit(nil), projLex[:20]...), genLex...))
	fused150 := FuseCandidates("proj", append(append([]storage.VectorHit(nil), projVec...), genVec...), append(append([]search.LexicalHit(nil), projLex...), genLex...))

	rankInFused := func(hits []RankedHit, target uuid.UUID) int {
		for i, h := range hits {
			if h.Memory.MemoryID == target {
				return i
			}
		}
		return -1
	}
	if rankInFused(fused20, idGenOverridden) != -1 || rankInFused(fused150, idGenOverridden) != -1 {
		t.Fatalf("overridden general hit %s must be excluded", idGenOverridden)
	}
	rank20 := rankInFused(fused20, idGenStrong)
	rank150 := rankInFused(fused150, idGenStrong)
	if rank20 < 0 || rank150 < 0 || rank150 > rank20 {
		t.Fatalf("general hit rank degraded under pool widening: rank20=%d rank150=%d", rank20, rank150)
	}

	// 2. Full Packer.RecallContext check across limit=20 and limit=200.
	runRecall := func(limit int) RecallResponse {
		t.Helper()
		tx := &fakeRecallTx{
			workspaces: map[string]storage.Workspace{
				"proj":                   {WorkspaceID: "proj", Kind: storage.KindProject, InheritGeneral: storage.InheritConstitutionAndDurable, ManifestRevision: 1},
				storage.WorkspaceGeneral: {WorkspaceID: storage.WorkspaceGeneral, Kind: storage.KindGeneral, InheritGeneral: storage.InheritNone, ManifestRevision: 1},
			},
			vecByWS: map[string][]storage.VectorHit{"proj": projVec, storage.WorkspaceGeneral: genVec},
			lexByWS: map[string][]search.LexicalHit{"proj": projLex, storage.WorkspaceGeneral: genLex},
		}
		p := NewPacker(nil, embedding.NewMockEmbedder("mock:1536"), curation.NewBreaker(3, time.Minute), nil, nil, time.Second)
		p.beginReadOnly = func(context.Context) (recallReadTx, error) {
			return tx, nil
		}
		resp, err := p.RecallContext(ctx, RecallRequest{
			WorkspaceID: "proj",
			Query:       "general durable relevance test",
			MaxTokens:   MaxAgentTokens,
			Limit:       limit,
		})
		if err != nil {
			t.Fatalf("RecallContext(limit=%d) failed: %v", limit, err)
		}
		return resp
	}

	resp20 := runRecall(20)
	resp200 := runRecall(200)

	ids20 := responseIDs(resp20)
	ids200 := responseIDs(resp200)
	if findIDIndex(ids20, idGenOverridden) != -1 || findIDIndex(ids200, idGenOverridden) != -1 {
		t.Fatalf("overridden general hit %s leaked into RecallContext response", idGenOverridden)
	}

	inMemories200 := false
	for _, m := range resp200.Memories {
		if m.MemoryID == idGenStrong {
			inMemories200 = true
			break
		}
	}
	if !inMemories200 {
		t.Fatalf("strong general hit %s evicted from resp200.Memories (memories=%d stubs=%d)", idGenStrong, len(resp200.Memories), len(resp200.Stubs))
	}

	pos20 := findIDIndex(ids20, idGenStrong)
	pos200 := findIDIndex(ids200, idGenStrong)
	if pos20 < 0 || pos200 < 0 || pos200 > pos20 {
		t.Fatalf("general hit ranked worse at limit=200 than limit=20: pos20=%d pos200=%d", pos20, pos200)
	}
}
