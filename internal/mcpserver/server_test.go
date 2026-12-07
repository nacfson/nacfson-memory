package mcpserver_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/nacfson/nacfson-memory/internal/mcpserver"
	"github.com/nacfson/nacfson-memory/internal/retrieval"
	"github.com/nacfson/nacfson-memory/internal/service"
	"github.com/nacfson/nacfson-memory/internal/storage"
)

type fakeMCPService struct {
	lastRecall retrieval.RecallRequest
	recallResp retrieval.RecallResponse
}

func (f *fakeMCPService) IngestWrite(context.Context, service.IngestWriteRequest) (service.IngestWriteResult, error) {
	return service.IngestWriteResult{}, nil
}

func (f *fakeMCPService) RecallContext(_ context.Context, req retrieval.RecallRequest) (retrieval.RecallResponse, error) {
	f.lastRecall = req
	return f.recallResp, nil
}

func (f *fakeMCPService) ExpandMemories(context.Context, retrieval.ExpandRequest) (retrieval.ExpandResponse, error) {
	return retrieval.ExpandResponse{}, nil
}

func (f *fakeMCPService) GetConstitution(context.Context, string) (service.ConstitutionResult, error) {
	return service.ConstitutionResult{}, nil
}

func (f *fakeMCPService) GetMemory(context.Context, uuid.UUID) (service.MemoryDetailResult, error) {
	return service.MemoryDetailResult{}, storage.ErrNotFound
}

func (f *fakeMCPService) ManualCreate(context.Context, service.ManualCreateRequest) (service.ManualMutationResult, error) {
	return service.ManualMutationResult{}, nil
}

func (f *fakeMCPService) ManualEdit(context.Context, service.ManualEditRequest) (service.ManualMutationResult, error) {
	return service.ManualMutationResult{}, nil
}

func (f *fakeMCPService) RevertMemory(context.Context, service.RevertMemoryRequest) (service.ManualMutationResult, error) {
	return service.ManualMutationResult{}, nil
}

func (f *fakeMCPService) SoftRetire(context.Context, service.SoftRetireRequest) (service.ManualMutationResult, error) {
	return service.ManualMutationResult{}, nil
}

func (f *fakeMCPService) HardPurge(context.Context, service.HardPurgeRequest) (storage.HardPurgeResult, error) {
	return storage.HardPurgeResult{}, nil
}

func (f *fakeMCPService) ConsumeConfirmToken(context.Context, service.ConsumeConfirmTokenRequest) error {
	return nil
}

func connectInMemoryMCP(t *testing.T, ctx context.Context, svc mcpserver.Service) *mcp.ClientSession {
	t.Helper()
	serverTx, clientTx := mcp.NewInMemoryTransports()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := mcpserver.NewServer(svc, logger)
	srvSess, err := srv.Connect(ctx, serverTx, nil)
	if err != nil {
		t.Fatalf("connect mcp server: %v", err)
	}
	t.Cleanup(func() { _ = srvSess.Close() })

	client := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "1.0.0"}, nil)
	cliSess, err := client.Connect(ctx, clientTx, nil)
	if err != nil {
		t.Fatalf("connect mcp client: %v", err)
	}
	t.Cleanup(func() { _ = cliSess.Close() })
	return cliSess
}

func TestMemoryRecallSchemaDocumentsCandidateLimit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	sess := connectInMemoryMCP(t, ctx, &fakeMCPService{})
	listRes, err := sess.ListTools(ctx, nil)
	if err != nil {
		t.Fatalf("ListTools failed: %v", err)
	}

	var recallTool *mcp.Tool
	for _, tl := range listRes.Tools {
		if tl.Name == "memory_recall" {
			recallTool = tl
			break
		}
	}
	if recallTool == nil {
		t.Fatalf("memory_recall tool not found in %+v", listRes.Tools)
	}

	rawSchema, err := json.Marshal(recallTool.InputSchema)
	if err != nil {
		t.Fatalf("marshal InputSchema: %v", err)
	}
	var parsed struct {
		Properties map[string]struct {
			Type        string `json:"type"`
			Description string `json:"description"`
		} `json:"properties"`
		Required []string `json:"required"`
	}
	if err := json.Unmarshal(rawSchema, &parsed); err != nil {
		t.Fatalf("unmarshal InputSchema %s: %v", rawSchema, err)
	}

	limitProp, ok := parsed.Properties["limit"]
	if !ok {
		t.Fatalf("expected 'limit' property in memory_recall InputSchema: %s", rawSchema)
	}
	if limitProp.Type != "integer" {
		t.Fatalf("limit.type = %q, want %q", limitProp.Type, "integer")
	}
	if !strings.Contains(limitProp.Description, "candidate_limit") {
		t.Fatalf("limit.description %q must mention candidate_limit", limitProp.Description)
	}
	if slices.Contains(parsed.Required, "limit") {
		t.Fatalf("limit must be optional, got required=%v", parsed.Required)
	}
}

func TestMemoryRecallForwardsLimitAndOrderOnly(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	id1 := uuid.MustParse("00000000-0000-7000-8000-000000000010")
	id2 := uuid.MustParse("00000000-0000-7000-8000-000000000020")
	id3 := uuid.MustParse("00000000-0000-7000-8000-000000000030")
	idStub := uuid.MustParse("00000000-0000-7000-8000-000000000040")

	svc := &fakeMCPService{
		recallResp: retrieval.RecallResponse{
			Memories: []retrieval.RecalledMemory{
				{MemoryID: id2, WorkspaceID: "bench", Durability: storage.DurabilityDurable, TopicKey: "second", CurationState: storage.CurationCuratorVerified, Version: 1, SummaryStub: "s2", Body: "b2"},
				{MemoryID: id1, WorkspaceID: "bench", Durability: storage.DurabilityDurable, TopicKey: "first", CurationState: storage.CurationCuratorVerified, Version: 1, SummaryStub: "s1", Body: "b1"},
				{MemoryID: id3, WorkspaceID: "bench", Durability: storage.DurabilityDurable, TopicKey: "third", CurationState: storage.CurationCuratorVerified, Version: 1, SummaryStub: "s3", Body: "b3"},
			},
			Stubs: []retrieval.MemoryStub{
				{MemoryID: idStub, WorkspaceID: "bench", Durability: storage.DurabilityDurable, TopicKey: "stub", CurationState: storage.CurationCuratorVerified, Version: 1, SummaryStub: "stub", Expandable: true},
			},
			ManifestETag:      `W/"ws:1"`,
			WorkspaceRevision: 1,
		},
	}

	sess := connectInMemoryMCP(t, ctx, svc)

	cases := []struct {
		name      string
		args      map[string]any
		wantLimit int
	}{
		{name: "omitted", args: map[string]any{"workspace_id": "bench", "query": "q"}, wantLimit: 0},
		{name: "zero", args: map[string]any{"workspace_id": "bench", "query": "q", "limit": 0}, wantLimit: 0},
		{name: "one", args: map[string]any{"workspace_id": "bench", "query": "q", "limit": 1}, wantLimit: 1},
		{name: "fifty", args: map[string]any{"workspace_id": "bench", "query": "q", "limit": 50}, wantLimit: 50},
		{name: "two_hundred", args: map[string]any{"workspace_id": "bench", "query": "q", "limit": 200}, wantLimit: 200},
		{name: "two_hundred_one", args: map[string]any{"workspace_id": "bench", "query": "q", "limit": 201}, wantLimit: 201},
	}

	wantOrder := []string{id2.String(), id1.String(), id3.String()}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res, err := sess.CallTool(ctx, &mcp.CallToolParams{
				Name:      "memory_recall",
				Arguments: tc.args,
			})
			if err != nil {
				t.Fatalf("CallTool failed: %v", err)
			}
			if res.IsError {
				t.Fatalf("unexpected tool IsError: %+v", res.Content)
			}
			if svc.lastRecall.Limit != tc.wantLimit {
				t.Fatalf("forwarded RecallRequest.Limit = %d, want %d", svc.lastRecall.Limit, tc.wantLimit)
			}
			if len(res.Content) == 0 {
				t.Fatalf("expected non-empty content")
			}
			tcBlock, ok := res.Content[0].(*mcp.TextContent)
			if !ok {
				t.Fatalf("expected *mcp.TextContent, got %T", res.Content[0])
			}

			var payload map[string]any
			if err := json.Unmarshal([]byte(tcBlock.Text), &payload); err != nil {
				t.Fatalf("unmarshal recall output: %v", err)
			}
			rawMems, _ := payload["memories"].([]any)
			if len(rawMems) != len(wantOrder) {
				t.Fatalf("expected %d memories, got %d", len(wantOrder), len(rawMems))
			}
			for i, rawItem := range rawMems {
				item, _ := rawItem.(map[string]any)
				if item["memory_id"] != wantOrder[i] {
					t.Fatalf("memories[%d].memory_id = %v, want %s", i, item["memory_id"], wantOrder[i])
				}
				if _, hasScore := item["score"]; hasScore {
					t.Fatalf("memories[%d] unexpectedly serialized 'score': %v", i, item)
				}
			}
			rawStubs, _ := payload["stubs"].([]any)
			for i, rawItem := range rawStubs {
				item, _ := rawItem.(map[string]any)
				if _, hasScore := item["score"]; hasScore {
					t.Fatalf("stubs[%d] unexpectedly serialized 'score': %v", i, item)
				}
			}
		})
	}
}
