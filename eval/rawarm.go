package eval

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/google/uuid"

	"github.com/nacfson/nacfson-memory/internal/curation"
	"github.com/nacfson/nacfson-memory/internal/retrieval"
)

const (
	rawArmBM25K1 = 1.2
	rawArmBM25B  = 0.75
)

type rawTurnDoc struct {
	seq       int
	sessionID string
	body      string
	tokens    []string
	tf        map[string]int
}

type scoredTurnDoc struct {
	doc   rawTurnDoc
	score float64
}

// PackRawArm ranks a sample's in-memory turns using Okapi BM25 (k1=1.2, b=0.75) over
// contentTokens against raw sample.Question, packs greedily within maxTokens using
// curation.CountTokens on the serialized RecallResponse JSON, and outputs chosen turns
// in stable chronological order without timestamps in Body.
func PackRawArm(sample Sample, maxTokens int) (retrieval.RecallResponse, string, int, error) {
	budget := retrieval.ClampMaxTokens(maxTokens)

	docs := make([]rawTurnDoc, 0)
	for _, sess := range sample.Sessions {
		for _, turn := range sess.Turns {
			body := formatIngestTurn(turn.Role, turn.Content)
			if body == "" {
				continue
			}
			toks := contentTokens(body)
			tf := make(map[string]int, len(toks))
			for _, tok := range toks {
				tf[tok]++
			}
			docs = append(docs, rawTurnDoc{
				seq:       len(docs),
				sessionID: sess.SessionID,
				body:      body,
				tokens:    toks,
				tf:        tf,
			})
		}
	}

	emptyResp := retrieval.RecallResponse{
		Memories: []retrieval.RecalledMemory{},
		Stubs:    []retrieval.MemoryStub{},
	}
	emptyBytes, err := json.Marshal(emptyResp)
	if err != nil {
		return retrieval.RecallResponse{}, "", 0, fmt.Errorf("marshal empty raw recall response: %w", err)
	}
	emptyJSON := string(emptyBytes)
	emptyToks := curation.CountTokens(emptyJSON)
	emptyResp.SerializedTokens = emptyToks

	if len(docs) == 0 {
		return emptyResp, emptyJSON, emptyToks, nil
	}

	ranked := rankRawTurnsBM25(sample.Question, docs)

	selected := make([]rawTurnDoc, 0, len(ranked))
	bestResp := emptyResp
	bestJSON := emptyJSON
	bestToks := emptyToks

	for _, cand := range ranked {
		candidateSet := make([]rawTurnDoc, len(selected)+1)
		copy(candidateSet, selected)
		candidateSet[len(selected)] = cand.doc
		sort.Slice(candidateSet, func(i, j int) bool {
			return candidateSet[i].seq < candidateSet[j].seq
		})

		resp := buildRawRecallResponse(sample.SampleID, candidateSet)
		rawBytes, err := json.Marshal(resp)
		if err != nil {
			return retrieval.RecallResponse{}, "", 0, fmt.Errorf("marshal raw recall response: %w", err)
		}
		rawStr := string(rawBytes)
		toks := curation.CountTokens(rawStr)
		if toks <= budget {
			selected = candidateSet
			resp.SerializedTokens = toks
			bestResp = resp
			bestJSON = rawStr
			bestToks = toks
		}
	}

	return bestResp, bestJSON, bestToks, nil
}

func rankRawTurnsBM25(question string, docs []rawTurnDoc) []scoredTurnDoc {
	qTokens := contentTokens(question)
	uniqueQ := make([]string, 0, len(qTokens))
	seenQ := make(map[string]struct{}, len(qTokens))
	for _, qt := range qTokens {
		if _, ok := seenQ[qt]; !ok {
			seenQ[qt] = struct{}{}
			uniqueQ = append(uniqueQ, qt)
		}
	}

	n := len(docs)
	df := make(map[string]int, len(uniqueQ))
	totalLen := 0
	for _, doc := range docs {
		totalLen += len(doc.tokens)
		for _, qt := range uniqueQ {
			if doc.tf[qt] > 0 {
				df[qt]++
			}
		}
	}
	avgdl := float64(totalLen) / float64(n)
	if avgdl == 0 {
		avgdl = 1.0
	}

	scored := make([]scoredTurnDoc, n)
	for i, doc := range docs {
		dl := float64(len(doc.tokens))
		score := 0.0
		for _, qt := range uniqueQ {
			tf := float64(doc.tf[qt])
			if tf == 0 {
				continue
			}
			docFreq := float64(df[qt])
			idf := math.Log((float64(n)-docFreq+0.5)/(docFreq+0.5) + 1.0)
			denom := tf + rawArmBM25K1*(1.0-rawArmBM25B+rawArmBM25B*(dl/avgdl))
			score += idf * (tf * (rawArmBM25K1 + 1.0)) / denom
		}
		scored[i] = scoredTurnDoc{doc: doc, score: score}
	}

	sort.Slice(scored, func(i, j int) bool {
		if scored[i].score != scored[j].score {
			return scored[i].score > scored[j].score
		}
		return scored[i].doc.seq < scored[j].doc.seq
	})
	return scored
}

func buildRawRecallResponse(sampleID string, selected []rawTurnDoc) retrieval.RecallResponse {
	memories := make([]retrieval.RecalledMemory, len(selected))
	for i, doc := range selected {
		memID := uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("raw:%s:%d", sampleID, doc.seq)))
		memories[i] = retrieval.RecalledMemory{
			MemoryID:      memID,
			WorkspaceID:   "raw-arm",
			Durability:    "working",
			TopicKey:      fmt.Sprintf("turn-%d", doc.seq+1),
			CurationState: "raw_turn",
			Version:       1,
			SummaryStub:   strings.TrimSpace(doc.sessionID),
			Body:          doc.body,
		}
	}
	return retrieval.RecallResponse{
		Memories: memories,
		Stubs:    []retrieval.MemoryStub{},
	}
}
