//go:build integration

package retrieval_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/nacfson/nacfson-memory/internal/curation"
	"github.com/nacfson/nacfson-memory/internal/embedding"
	"github.com/nacfson/nacfson-memory/internal/graph"
	"github.com/nacfson/nacfson-memory/internal/retrieval"
	"github.com/nacfson/nacfson-memory/internal/search"
	"github.com/nacfson/nacfson-memory/internal/storage"
	"github.com/nacfson/nacfson-memory/internal/testutil"
)

type failingEmbedder struct {
	err error
}

func (f failingEmbedder) SpaceID() string { return "mock/embed:1536" }
func (f failingEmbedder) Dimensions() int { return 1536 }
func (f failingEmbedder) EmbedBatch(context.Context, []string) ([][]float32, error) {
	return nil, f.err
}

func TestRecallAndExpandIntegration(t *testing.T) {
	ctx := context.Background()
	store := testutil.OpenTestDB(t)
	emb := embedding.NewMockEmbedder("mock/embed:1536")
	lx := search.NewLexicalSearch()
	dg := graph.NewDependencyGraph()

	if err := storage.EnsureWorkspace(ctx, store.CurationPool, "payments"); err != nil {
		t.Fatalf("ensure payments: %v", err)
	}
	if err := storage.EnsureWorkspace(ctx, store.CurationPool, "other"); err != nil {
		t.Fatalf("ensure other: %v", err)
	}

	tx, err := store.CurationPool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin seed tx: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	embedText := func(topic, stub, body string) []float32 {
		vecs, err := emb.EmbedBatch(ctx, []string{embedding.FormatMemoryText(topic, stub, body)})
		if err != nil {
			t.Fatalf("mock embed: %v", err)
		}
		return vecs[0]
	}

	// General constitution + general durable + general overridden durable.
	if _, err := storage.CreateMemoryTx(ctx, tx, storage.CreateMemoryParams{
		WorkspaceID: storage.WorkspaceGeneral, Durability: storage.DurabilityConstitution,
		TopicKey: "reply-style", CurationState: storage.CurationUserExplicit,
		SummaryStub: "Respond concisely", Body: "Respond in concise English.", TokenCount: 5,
	}); err != nil {
		t.Fatalf("seed general constitution: %v", err)
	}
	genTZ, err := storage.CreateMemoryTx(ctx, tx, storage.CreateMemoryParams{
		WorkspaceID: storage.WorkspaceGeneral, Durability: storage.DurabilityDurable,
		TopicKey: "home-timezone", CurationState: storage.CurationCuratorVerified,
		SummaryStub: "Seoul timezone", Body: "User lives in Asia/Seoul timezone.", TokenCount: 8,
		Embedding:        embedText("home-timezone", "Seoul timezone", "User lives in Asia/Seoul timezone."),
		EmbeddingSpaceID: emb.SpaceID(),
	})
	if err != nil {
		t.Fatalf("seed general durable: %v", err)
	}
	if _, err := storage.CreateMemoryTx(ctx, tx, storage.CreateMemoryParams{
		WorkspaceID: storage.WorkspaceGeneral, Durability: storage.DurabilityDurable,
		TopicKey: "primary-db", CurationState: storage.CurationCuratorVerified,
		SummaryStub: "General Postgres default", Body: "User likes SQLite for small personal scripts.", TokenCount: 8,
		Embedding:        embedText("primary-db", "General Postgres default", "User likes SQLite for small personal scripts."),
		EmbeddingSpaceID: emb.SpaceID(),
	}); err != nil {
		t.Fatalf("seed general override target: %v", err)
	}

	// Project old DB superseded by PG17, with dependent WAL memory triggering premise_drifted.
	oldDB, err := storage.CreateMemoryTx(ctx, tx, storage.CreateMemoryParams{
		WorkspaceID: "payments", Durability: storage.DurabilityDurable,
		TopicKey: "primary-db", CurationState: storage.CurationCuratorVerified,
		SummaryStub: "Use SQLite v1", Body: "Use SQLite local prototype.", TokenCount: 5,
	})
	if err != nil {
		t.Fatalf("seed oldDB: %v", err)
	}
	walDep, err := storage.CreateMemoryTx(ctx, tx, storage.CreateMemoryParams{
		WorkspaceID: "payments", Durability: storage.DurabilityWorking,
		TopicKey: "wal-pragma", CurationState: storage.CurationCuratorVerified,
		SummaryStub: "SQLite WAL mode pragma", Body: "Configure SQLite journal_mode=WAL checkpoint pragma.", TokenCount: 9,
		Embedding:        embedText("wal-pragma", "SQLite WAL mode pragma", "Configure SQLite journal_mode=WAL checkpoint pragma."),
		EmbeddingSpaceID: emb.SpaceID(),
	})
	if err != nil {
		t.Fatalf("seed walDep: %v", err)
	}
	if err := dg.UpsertEdges(ctx, tx, "payments", walDep.MemoryID, 1, []graph.EdgeSpec{{
		TargetMemoryID: oldDB.MemoryID, ExpectedToRev: 1, Rationale: "WAL pragma assumes SQLite storage",
	}}); err != nil {
		t.Fatalf("link walDep -> oldDB: %v", err)
	}
	newDB, err := storage.SupersedeMemoryTx(ctx, tx, storage.SupersedeMemoryParams{
		WorkspaceID: "payments", OldMemoryID: oldDB.MemoryID, Durability: storage.DurabilityDurable,
		TopicKey: "primary-db", CurationState: storage.CurationCuratorVerified,
		SummaryStub: "Use PostgreSQL 17 with pgvector", Body: "Primary database migrated to PostgreSQL 17.", TokenCount: 8,
		Embedding:        embedText("primary-db", "Use PostgreSQL 17 with pgvector", "Primary database migrated to PostgreSQL 17."),
		EmbeddingSpaceID: emb.SpaceID(),
	})
	if err != nil {
		t.Fatalf("supersede oldDB -> newDB: %v", err)
	}
	foreignMem, err := storage.CreateMemoryTx(ctx, tx, storage.CreateMemoryParams{
		WorkspaceID: "other", Durability: storage.DurabilityDurable,
		TopicKey: "foreign", CurationState: storage.CurationCuratorVerified,
		SummaryStub: "Other project secret", Body: "Belongs to other workspace", TokenCount: 4,
	})
	if err != nil {
		t.Fatalf("seed foreign: %v", err)
	}
	if _, err := storage.BumpRevisionTx(ctx, tx, "payments", false); err != nil {
		t.Fatalf("bump payments rev: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit seed tx: %v", err)
	}

	packer := retrieval.NewPacker(store, emb, curation.NewBreaker(3, time.Minute), lx, dg, 2*time.Second)

	// 1. Recall combines general constitution + project hits (with drifted WAL dep) + non-overridden general durable.
	resp, err := packer.RecallContext(ctx, retrieval.RecallRequest{
		WorkspaceID: "payments",
		Query:       "SQLite WAL PostgreSQL 17 Seoul timezone",
		MaxTokens:   2000,
	})
	if err != nil {
		t.Fatalf("RecallContext failed: %v", err)
	}
	if resp.Degraded || resp.SerializedTokens > 2000 {
		t.Fatalf("unexpected degraded or over-budget recall: degraded=%v toks=%d", resp.Degraded, resp.SerializedTokens)
	}
	var sawConst, sawWALDrifted, sawGeneralTZ, sawGeneralOverride bool
	for _, m := range resp.Memories {
		if m.Durability == storage.DurabilityConstitution && m.TopicKey == "reply-style" {
			sawConst = true
		}
		if m.MemoryID == walDep.MemoryID && m.PremiseDrifted && len(m.Dependencies) == 1 && m.Dependencies[0].ReplacementMemoryID != nil && *m.Dependencies[0].ReplacementMemoryID == newDB.MemoryID {
			sawWALDrifted = true
		}
		if m.MemoryID == genTZ.MemoryID {
			sawGeneralTZ = true
		}
		if m.WorkspaceID == storage.WorkspaceGeneral && m.TopicKey == "primary-db" {
			sawGeneralOverride = true
		}
	}
	if !sawConst || !sawWALDrifted || !sawGeneralTZ || sawGeneralOverride {
		t.Fatalf("unexpected recall composition: const=%v walDrifted=%v genTZ=%v genOverride=%v resp=%+v", sawConst, sawWALDrifted, sawGeneralTZ, sawGeneralOverride, resp)
	}

	// 2. Unknown workspace returns empty non-degraded result cleanly.
	unknownResp, err := packer.RecallContext(ctx, retrieval.RecallRequest{
		WorkspaceID: "never-created-ws", Query: "anything", MaxTokens: 500,
	})
	if err != nil || unknownResp.Degraded || len(unknownResp.Memories) != 0 {
		t.Fatalf("unexpected unknown workspace response: %+v err=%v", unknownResp, err)
	}

	// 3. Embedder outage triggers degraded=true with lexical + constitution results.
	degradedPacker := retrieval.NewPacker(store, failingEmbedder{err: errors.New("embed down")}, curation.NewBreaker(3, time.Minute), lx, dg, time.Second)
	degResp, err := degradedPacker.RecallContext(ctx, retrieval.RecallRequest{
		WorkspaceID: "payments", Query: "PostgreSQL", MaxTokens: 1000,
	})
	if err != nil || !degResp.Degraded || len(degResp.Memories) == 0 {
		t.Fatalf("expected degraded lexical fallback recall, got %+v err=%v", degResp, err)
	}

	// 4. ExpandMemories authorizes project + general, rejects foreign workspace ID.
	expResp, err := packer.ExpandMemories(ctx, retrieval.ExpandRequest{
		WorkspaceID: "payments",
		MemoryIDs:   []uuid.UUID{walDep.MemoryID, genTZ.MemoryID},
		MaxTokens:   2000,
	})
	if err != nil || len(expResp.Memories) != 2 || len(expResp.Edges) != 1 || !expResp.Edges[0].PremiseDrifted {
		t.Fatalf("unexpected ExpandMemories response: %+v err=%v", expResp, err)
	}
	if _, err := packer.ExpandMemories(ctx, retrieval.ExpandRequest{
		WorkspaceID: "payments",
		MemoryIDs:   []uuid.UUID{foreignMem.MemoryID},
	}); !errors.Is(err, storage.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput expanding foreign workspace memory, got %v", err)
	}

	// Switch payments inherit_general='none' -> general IDs must now be rejected.
	if _, err := storage.UpdateInheritGeneral(ctx, store.CurationPool, "payments", storage.InheritNone); err != nil {
		t.Fatalf("update inherit_general: %v", err)
	}
	if _, err := packer.ExpandMemories(ctx, retrieval.ExpandRequest{
		WorkspaceID: "payments",
		MemoryIDs:   []uuid.UUID{genTZ.MemoryID},
	}); !errors.Is(err, storage.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput when inherit_general='none', got %v", err)
	}
	_ = strings.TrimSpace
}

func TestRecallCandidateLimitIntegration(t *testing.T) {
	ctx := context.Background()
	store := testutil.OpenTestDB(t)
	emb := embedding.NewMockEmbedder("mock/embed:1536")
	lx := search.NewLexicalSearch()
	dg := graph.NewDependencyGraph()

	for _, wsID := range []string{"bench-vec", "bench-lex", "bench-clamp-vec", "bench-clamp-lex"} {
		if _, err := storage.CreateWorkspace(ctx, store.CurationPool, wsID, storage.InheritNone); err != nil {
			t.Fatalf("create %s workspace: %v", wsID, err)
		}
	}

	makeBasis := func(query string) ([]float32, func(float32, float32) []float32) {
		vecs, err := emb.EmbedBatch(ctx, []string{query})
		if err != nil {
			t.Fatalf("embed %q: %v", query, err)
		}
		qVec := vecs[0]
		oVec := make([]float32, len(qVec))
		for i := range oVec {
			if i%2 == 0 {
				oVec[i] = -qVec[(i+1)%len(qVec)]
			} else {
				oVec[i] = qVec[(i-1)%len(qVec)]
			}
		}
		blend := func(qWeight, oWeight float32) []float32 {
			out := make([]float32, len(qVec))
			for i := range out {
				out[i] = qWeight*qVec[i] + oWeight*oVec[i]
			}
			return out
		}
		return qVec, blend
	}

	collectIDs := func(resp retrieval.RecallResponse) []uuid.UUID {
		ids := make([]uuid.UUID, 0, len(resp.Memories)+len(resp.Stubs))
		for _, m := range resp.Memories {
			ids = append(ids, m.MemoryID)
		}
		for _, s := range resp.Stubs {
			ids = append(ids, s.MemoryID)
		}
		return ids
	}

	assertAllLimits := func(t *testing.T, limits []int, want int, channel string) {
		t.Helper()
		if len(limits) == 0 {
			t.Fatalf("%s channel recorded 0 queries, want >= 1", channel)
		}
		for i, got := range limits {
			if got != want {
				t.Fatalf("%s query[%d] LIMIT = %d, want %d (all=%v)", channel, i, got, want, limits)
			}
		}
	}

	packer := retrieval.NewPacker(store, emb, curation.NewBreaker(3, time.Minute), lx, dg, 2*time.Second)
	rec := retrieval.AttachQueryLimitRecorder(packer)

	// 1. Vector channel widens independently + exact 0->20 default.
	t.Run("vector_channel_widens_independently_and_exact_zero_default", func(t *testing.T) {
		qVec, _ := makeBasis("vecchannelprobe")
		tx, err := store.CurationPool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin bench-vec seed tx: %v", err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		for i := 0; i < 210; i++ {
			if _, err := storage.CreateMemoryTx(ctx, tx, storage.CreateMemoryParams{
				WorkspaceID:      "bench-vec",
				Durability:       storage.DurabilityDurable,
				TopicKey:         fmt.Sprintf("v-%03d", i),
				CurationState:    storage.CurationCuratorVerified,
				SummaryStub:      "s",
				Body:             "unrelated",
				TokenCount:       1,
				Embedding:        qVec,
				EmbeddingSpaceID: emb.SpaceID(),
			}); err != nil {
				t.Fatalf("seed bench-vec %d: %v", i, err)
			}
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit bench-vec seed tx: %v", err)
		}

		rec.Reset()
		resp0, err := packer.RecallContext(ctx, retrieval.RecallRequest{WorkspaceID: "bench-vec", Query: "vecchannelprobe"})
		if err != nil {
			t.Fatalf("recall limit=0: %v", err)
		}
		assertAllLimits(t, rec.VecLimits, 20, "vector")
		assertAllLimits(t, rec.LexLimits, 20, "lexical")
		if got := len(resp0.Memories) + len(resp0.Stubs); got != 20 {
			t.Fatalf("limit=0 expected exact 20 items, got %d", got)
		}

		rec.Reset()
		resp1, err := packer.RecallContext(ctx, retrieval.RecallRequest{WorkspaceID: "bench-vec", Query: "vecchannelprobe", Limit: 1})
		if err != nil {
			t.Fatalf("recall limit=1: %v", err)
		}
		assertAllLimits(t, rec.VecLimits, 1, "vector")
		assertAllLimits(t, rec.LexLimits, 1, "lexical")
		if got := len(resp1.Memories) + len(resp1.Stubs); got != 1 {
			t.Fatalf("limit=1 expected 1 item, got %d", got)
		}

		rec.Reset()
		resp200, err := packer.RecallContext(ctx, retrieval.RecallRequest{WorkspaceID: "bench-vec", Query: "vecchannelprobe", Limit: 200})
		if err != nil {
			t.Fatalf("recall limit=200: %v", err)
		}
		assertAllLimits(t, rec.VecLimits, 200, "vector")
		assertAllLimits(t, rec.LexLimits, 200, "lexical")
		if got := len(resp200.Memories) + len(resp200.Stubs); got <= 20 || resp200.SerializedTokens > retrieval.MaxAgentTokens {
			t.Fatalf("limit=200 expected > 20 items within 2000 tokens, got items=%d toks=%d", got, resp200.SerializedTokens)
		}
	})

	// 2. Lexical channel widens independently + exact 0->20 default.
	t.Run("lexical_channel_widens_independently_and_exact_zero_default", func(t *testing.T) {
		tx, err := store.CurationPool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin bench-lex seed tx: %v", err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		for i := 0; i < 210; i++ {
			if _, err := storage.CreateMemoryTx(ctx, tx, storage.CreateMemoryParams{
				WorkspaceID:   "bench-lex",
				Durability:    storage.DurabilityDurable,
				TopicKey:      fmt.Sprintf("l-%03d", i),
				CurationState: storage.CurationCuratorVerified,
				SummaryStub:   "s",
				Body:          "lexchannelprobe",
				TokenCount:    1,
			}); err != nil {
				t.Fatalf("seed bench-lex %d: %v", i, err)
			}
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit bench-lex seed tx: %v", err)
		}

		rec.Reset()
		resp0, err := packer.RecallContext(ctx, retrieval.RecallRequest{WorkspaceID: "bench-lex", Query: "lexchannelprobe"})
		if err != nil {
			t.Fatalf("recall limit=0: %v", err)
		}
		assertAllLimits(t, rec.VecLimits, 20, "vector")
		assertAllLimits(t, rec.LexLimits, 20, "lexical")
		if got := len(resp0.Memories) + len(resp0.Stubs); got != 20 {
			t.Fatalf("limit=0 expected exact 20 items, got %d", got)
		}

		rec.Reset()
		resp1, err := packer.RecallContext(ctx, retrieval.RecallRequest{WorkspaceID: "bench-lex", Query: "lexchannelprobe", Limit: 1})
		if err != nil {
			t.Fatalf("recall limit=1: %v", err)
		}
		assertAllLimits(t, rec.VecLimits, 1, "vector")
		assertAllLimits(t, rec.LexLimits, 1, "lexical")
		if got := len(resp1.Memories) + len(resp1.Stubs); got != 1 {
			t.Fatalf("limit=1 expected 1 item, got %d", got)
		}

		rec.Reset()
		resp200, err := packer.RecallContext(ctx, retrieval.RecallRequest{WorkspaceID: "bench-lex", Query: "lexchannelprobe", Limit: 200})
		if err != nil {
			t.Fatalf("recall limit=200: %v", err)
		}
		assertAllLimits(t, rec.VecLimits, 200, "vector")
		assertAllLimits(t, rec.LexLimits, 200, "lexical")
		if got := len(resp200.Memories) + len(resp200.Stubs); got <= 20 || resp200.SerializedTokens > retrieval.MaxAgentTokens {
			t.Fatalf("limit=200 expected > 20 items within 2000 tokens, got items=%d toks=%d", got, resp200.SerializedTokens)
		}
	})

	// 3. 201 clamps to 200 before packing on the vector leg (behavioral canary at rank 201).
	t.Run("limit_201_clamps_to_200_before_packing_vector_leg", func(t *testing.T) {
		_, blendVec := makeBasis("vclampprobe")
		tx, err := store.CurationPool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin bench-clamp-vec seed tx: %v", err)
		}
		defer func() { _ = tx.Rollback(ctx) }()

		memA, err := storage.CreateMemoryTx(ctx, tx, storage.CreateMemoryParams{
			WorkspaceID:   "bench-clamp-vec",
			Durability:    storage.DurabilityDurable,
			TopicKey:      "canary-a",
			CurationState: storage.CurationCuratorVerified,
			SummaryStub:   "vclampprobe",
			Body:          "vclampprobe vclampprobe vclampprobe",
			TokenCount:    4,
		})
		if err != nil {
			t.Fatalf("seed memA: %v", err)
		}
		memB, err := storage.CreateMemoryTx(ctx, tx, storage.CreateMemoryParams{
			WorkspaceID:      "bench-clamp-vec",
			Durability:       storage.DurabilityDurable,
			TopicKey:         "canary-b",
			CurationState:    storage.CurationCuratorVerified,
			SummaryStub:      "s",
			Body:             "vclampprobe",
			TokenCount:       2,
			Embedding:        blendVec(0.50, 0.50),
			EmbeddingSpaceID: emb.SpaceID(),
		})
		if err != nil {
			t.Fatalf("seed memB: %v", err)
		}
		for i := 0; i < 200; i++ {
			if _, err := storage.CreateMemoryTx(ctx, tx, storage.CreateMemoryParams{
				WorkspaceID:      "bench-clamp-vec",
				Durability:       storage.DurabilityWorking,
				TopicKey:         fmt.Sprintf("f-%03d", i),
				CurationState:    storage.CurationCuratorVerified,
				SummaryStub:      "s",
				Body:             "unrelated",
				TokenCount:       1,
				Embedding:        blendVec(0.95, 0.05),
				EmbeddingSpaceID: emb.SpaceID(),
			}); err != nil {
				t.Fatalf("seed filler %d: %v", i, err)
			}
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit bench-clamp-vec seed tx: %v", err)
		}

		resp200, err := packer.RecallContext(ctx, retrieval.RecallRequest{WorkspaceID: "bench-clamp-vec", Query: "vclampprobe", Limit: 200})
		if err != nil {
			t.Fatalf("recall limit=200: %v", err)
		}
		resp200Repeat, err := packer.RecallContext(ctx, retrieval.RecallRequest{WorkspaceID: "bench-clamp-vec", Query: "vclampprobe", Limit: 200})
		if err != nil {
			t.Fatalf("recall limit=200 repeat: %v", err)
		}

		rec.Reset()
		resp201, err := packer.RecallContext(ctx, retrieval.RecallRequest{WorkspaceID: "bench-clamp-vec", Query: "vclampprobe", Limit: 201})
		if err != nil {
			t.Fatalf("recall limit=201: %v", err)
		}
		assertAllLimits(t, rec.VecLimits, 200, "vector")
		assertAllLimits(t, rec.LexLimits, 200, "lexical")

		if len(resp201.Memories) < 2 || resp201.Memories[0].MemoryID != memA.MemoryID || resp201.Memories[1].MemoryID != memB.MemoryID {
			t.Fatalf("expected [memA=%s, memB=%s] at top of limit=201 (201 unclamped flips rank 201), got %+v", memA.MemoryID, memB.MemoryID, resp201.Memories)
		}
		if !reflect.DeepEqual(collectIDs(resp201), collectIDs(resp200)) || !reflect.DeepEqual(collectIDs(resp200), collectIDs(resp200Repeat)) {
			t.Fatalf("limit=201 and repeated limit=200 outputs differed")
		}
	})

	// 4. 201 clamps to 200 before packing on the lexical leg (behavioral canary at rank 201).
	t.Run("limit_201_clamps_to_200_before_packing_lexical_leg", func(t *testing.T) {
		qVec, blendVec := makeBasis("lclampprobe")
		tx, err := store.CurationPool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin bench-clamp-lex seed tx: %v", err)
		}
		defer func() { _ = tx.Rollback(ctx) }()

		memC, err := storage.CreateMemoryTx(ctx, tx, storage.CreateMemoryParams{
			WorkspaceID:      "bench-clamp-lex",
			Durability:       storage.DurabilityDurable,
			TopicKey:         "canary-c",
			CurationState:    storage.CurationCuratorVerified,
			SummaryStub:      "s",
			Body:             "unrelated",
			TokenCount:       1,
			Embedding:        qVec,
			EmbeddingSpaceID: emb.SpaceID(),
		})
		if err != nil {
			t.Fatalf("seed memC: %v", err)
		}
		memD, err := storage.CreateMemoryTx(ctx, tx, storage.CreateMemoryParams{
			WorkspaceID:      "bench-clamp-lex",
			Durability:       storage.DurabilityDurable,
			TopicKey:         "canary-d",
			CurationState:    storage.CurationCuratorVerified,
			SummaryStub:      "s",
			Body:             "lclampprobe",
			TokenCount:       2,
			Embedding:        blendVec(0.95, 0.05),
			EmbeddingSpaceID: emb.SpaceID(),
		})
		if err != nil {
			t.Fatalf("seed memD: %v", err)
		}
		for i := 0; i < 200; i++ {
			if _, err := storage.CreateMemoryTx(ctx, tx, storage.CreateMemoryParams{
				WorkspaceID:   "bench-clamp-lex",
				Durability:    storage.DurabilityWorking,
				TopicKey:      fmt.Sprintf("f-%03d", i),
				CurationState: storage.CurationCuratorVerified,
				SummaryStub:   "lclampprobe",
				Body:          "lclampprobe lclampprobe lclampprobe",
				TokenCount:    4,
			}); err != nil {
				t.Fatalf("seed filler %d: %v", i, err)
			}
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit bench-clamp-lex seed tx: %v", err)
		}

		resp200, err := packer.RecallContext(ctx, retrieval.RecallRequest{WorkspaceID: "bench-clamp-lex", Query: "lclampprobe", Limit: 200})
		if err != nil {
			t.Fatalf("recall limit=200: %v", err)
		}

		rec.Reset()
		resp201, err := packer.RecallContext(ctx, retrieval.RecallRequest{WorkspaceID: "bench-clamp-lex", Query: "lclampprobe", Limit: 201})
		if err != nil {
			t.Fatalf("recall limit=201: %v", err)
		}
		assertAllLimits(t, rec.VecLimits, 200, "vector")
		assertAllLimits(t, rec.LexLimits, 200, "lexical")

		if len(resp201.Memories) < 2 || resp201.Memories[0].MemoryID != memC.MemoryID || resp201.Memories[1].MemoryID != memD.MemoryID {
			t.Fatalf("expected [memC=%s, memD=%s] at top of limit=201 (201 unclamped flips rank 201), got %+v", memC.MemoryID, memD.MemoryID, resp201.Memories)
		}
		if !reflect.DeepEqual(collectIDs(resp201), collectIDs(resp200)) {
			t.Fatalf("limit=201 and limit=200 outputs differed")
		}
	})

	// 5. MaxTokens still caps serialized output even at Limit=200.
	t.Run("max_tokens_still_caps_at_high_limit", func(t *testing.T) {
		rec.Reset()
		respTight, err := packer.RecallContext(ctx, retrieval.RecallRequest{
			WorkspaceID: "bench-vec",
			Query:       "vecchannelprobe",
			Limit:       200,
			MaxTokens:   400,
		})
		if err != nil {
			t.Fatalf("recall limit=200 max_tokens=400: %v", err)
		}
		assertAllLimits(t, rec.VecLimits, 200, "vector")
		if respTight.SerializedTokens > 400 {
			t.Fatalf("expected SerializedTokens <= 400, got %d", respTight.SerializedTokens)
		}
	})
}

func TestRecallGeneralHitNotDemotedByPoolWideningIntegration(t *testing.T) {
	ctx := context.Background()
	store := testutil.OpenTestDB(t)
	emb := embedding.NewMockEmbedder("mock/embed:1536")
	lx := search.NewLexicalSearch()
	dg := graph.NewDependencyGraph()

	if _, err := storage.CreateWorkspace(ctx, store.CurationPool, "proj", storage.InheritConstitutionAndDurable); err != nil {
		t.Fatalf("create proj workspace: %v", err)
	}

	vecs, err := emb.EmbedBatch(ctx, []string{"auroradeploy"})
	if err != nil {
		t.Fatalf("embed query: %v", err)
	}
	queryVec := vecs[0]
	orthoVec := make([]float32, len(queryVec))
	for i := range orthoVec {
		if i%2 == 0 {
			orthoVec[i] = -queryVec[(i+1)%len(queryVec)]
		} else {
			orthoVec[i] = queryVec[(i-1)%len(queryVec)]
		}
	}
	blendVec := func(qWeight, oWeight float32) []float32 {
		out := make([]float32, len(queryVec))
		for i := range out {
			out[i] = qWeight*queryVec[i] + oWeight*orthoVec[i]
		}
		return out
	}

	tx, err := store.CurationPool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin seed tx: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Seed 150 active durable project memories whose total exceeds MaxAgentTokens (2000).
	// Give proj-weak-000 a moderately stronger match than proj-weak-001..149 so it stays in the
	// top-20 project candidates and reliably overrides the general entry sharing topic_key "proj-weak-000".
	weakPad := strings.Repeat("context detail ", 12)
	for i := 0; i < 150; i++ {
		vec := blendVec(0.55, 0.45)
		body := fmt.Sprintf("auroradeploy baseline project record %d %s", i, weakPad)
		if i == 0 {
			vec = blendVec(0.85, 0.15)
			body = fmt.Sprintf("auroradeploy auroradeploy baseline project record 0 %s", weakPad)
		}
		if _, err := storage.CreateMemoryTx(ctx, tx, storage.CreateMemoryParams{
			WorkspaceID:      "proj",
			Durability:       storage.DurabilityDurable,
			TopicKey:         fmt.Sprintf("proj-weak-%03d", i),
			CurationState:    storage.CurationCuratorVerified,
			SummaryStub:      fmt.Sprintf("proj record %03d", i),
			Body:             body,
			TokenCount:       35,
			Embedding:        vec,
			EmbeddingSpaceID: emb.SpaceID(),
		}); err != nil {
			t.Fatalf("seed project memory %d: %v", i, err)
		}
	}

	// Non-overridden general durable memory matching both channels near-perfectly.
	genStrong, err := storage.CreateMemoryTx(ctx, tx, storage.CreateMemoryParams{
		WorkspaceID:      storage.WorkspaceGeneral,
		Durability:       storage.DurabilityDurable,
		TopicKey:         "auroradeploy",
		CurationState:    storage.CurationCuratorVerified,
		SummaryStub:      "auroradeploy personal preference",
		Body:             "auroradeploy auroradeploy auroradeploy exact personal preference",
		TokenCount:       10,
		Embedding:        queryVec,
		EmbeddingSpaceID: emb.SpaceID(),
	})
	if err != nil {
		t.Fatalf("seed strong general memory: %v", err)
	}

	// Overridden general durable memory sharing topic_key with proj-weak-000.
	genOverridden, err := storage.CreateMemoryTx(ctx, tx, storage.CreateMemoryParams{
		WorkspaceID:      storage.WorkspaceGeneral,
		Durability:       storage.DurabilityDurable,
		TopicKey:         "proj-weak-000",
		CurationState:    storage.CurationCuratorVerified,
		SummaryStub:      "auroradeploy overridden general preference",
		Body:             "auroradeploy auroradeploy auroradeploy overridden personal preference",
		TokenCount:       10,
		Embedding:        queryVec,
		EmbeddingSpaceID: emb.SpaceID(),
	})
	if err != nil {
		t.Fatalf("seed overridden general memory: %v", err)
	}

	if _, err := storage.BumpRevisionTx(ctx, tx, "proj", false); err != nil {
		t.Fatalf("bump proj rev: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit seed tx: %v", err)
	}

	packer := retrieval.NewPacker(store, emb, curation.NewBreaker(3, time.Minute), lx, dg, 2*time.Second)

	collectIDs := func(resp retrieval.RecallResponse) []uuid.UUID {
		ids := make([]uuid.UUID, 0, len(resp.Memories)+len(resp.Stubs))
		for _, m := range resp.Memories {
			ids = append(ids, m.MemoryID)
		}
		for _, s := range resp.Stubs {
			ids = append(ids, s.MemoryID)
		}
		return ids
	}
	findID := func(ids []uuid.UUID, target uuid.UUID) int {
		for i, id := range ids {
			if id == target {
				return i
			}
		}
		return -1
	}

	resp20, err := packer.RecallContext(ctx, retrieval.RecallRequest{
		WorkspaceID: "proj",
		Query:       "auroradeploy",
		MaxTokens:   retrieval.MaxAgentTokens,
		Limit:       20,
	})
	if err != nil {
		t.Fatalf("recall limit=20: %v", err)
	}
	resp200, err := packer.RecallContext(ctx, retrieval.RecallRequest{
		WorkspaceID: "proj",
		Query:       "auroradeploy",
		MaxTokens:   retrieval.MaxAgentTokens,
		Limit:       200,
	})
	if err != nil {
		t.Fatalf("recall limit=200: %v", err)
	}

	if got200Total := len(resp200.Memories) + len(resp200.Stubs); got200Total >= 151 {
		t.Fatalf("expected token budget eviction below 151 items, got %d", got200Total)
	}

	ids20 := collectIDs(resp20)
	ids200 := collectIDs(resp200)
	if findID(ids20, genOverridden.MemoryID) != -1 || findID(ids200, genOverridden.MemoryID) != -1 {
		t.Fatalf("overridden general memory %s leaked into recall output", genOverridden.MemoryID)
	}

	inMemories200 := false
	for _, m := range resp200.Memories {
		if m.MemoryID == genStrong.MemoryID {
			inMemories200 = true
			break
		}
	}
	if !inMemories200 {
		t.Fatalf("strong general hit %s evicted from resp200.Memories (memories=%d stubs=%d)", genStrong.MemoryID, len(resp200.Memories), len(resp200.Stubs))
	}

	pos20 := findID(ids20, genStrong.MemoryID)
	pos200 := findID(ids200, genStrong.MemoryID)
	if pos20 < 0 || pos200 < 0 || pos200 > pos20 {
		t.Fatalf("general hit ranked worse at limit=200 than limit=20: pos20=%d pos200=%d", pos20, pos200)
	}
}
