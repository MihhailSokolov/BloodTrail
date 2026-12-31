// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"
	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/drivers/pg"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/interpret"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// prebuiltTexts returns the query texts of BloodHound's pre-built queries.
func prebuiltTexts(t testing.TB) []string {
	t.Helper()
	var texts []string
	for _, file := range []string{"agt.json", "agi.json", "selectors.json"} {
		data, err := os.ReadFile(filepath.Join("..", "..", "testdata", "prebuilt", file))
		if err != nil {
			t.Fatalf("read %s: %v", file, err)
		}
		var entries []struct {
			Query string `json:"query"`
		}
		if err := json.Unmarshal(data, &entries); err != nil {
			t.Fatalf("decode %s: %v", file, err)
		}
		for _, entry := range entries {
			texts = append(texts, entry.Query)
		}
	}
	return texts
}

// corpusKindView is a View whose kind table names every label and
// relationship type texts mention, at ids from first on.
func corpusKindView(t testing.TB, texts []string, first snapshot.KindID, drop string) *snapshot.View {
	t.Helper()
	seen := map[string]bool{}
	for _, text := range texts {
		for _, m := range benchKindPattern.FindAllStringSubmatch(text, -1) {
			seen[m[1]] = true
		}
	}
	var names []string
	for name := range seen {
		if name != drop {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	kinds := map[snapshot.KindID]string{}
	for i, name := range names {
		kinds[first+snapshot.KindID(i)] = name
	}
	b := snapshot.NewBuilder(1)
	b.SetKinds(kinds)
	snap, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	return snapshot.NewView(snap)
}

// TestGateVerdictCacheMatchesTranslation: for every pre-built query, the
// verdict the cache hands back -- on the miss that fills it and on the hit
// that follows -- is the verdict a fresh translation gives, under the linked
// dialect, on the View it was cached on and on Views whose kind tables
// differ: every id moved, or one kind gone. A different kind table never
// reuses a verdict translated against another.
func TestGateVerdictCacheMatchesTranslation(t *testing.T) {
	texts := prebuiltTexts(t)
	d := graphtest.TestDialect()
	views := map[string]*snapshot.View{
		"base":      corpusKindView(t, texts, 1, ""),
		"moved ids": corpusKindView(t, texts, 500, ""),
		"no Group":  corpusKindView(t, texts, 1, "Group"),
		"no Base":   corpusKindView(t, texts, 1, "Base"),
	}
	order := []string{"base", "moved ids", "base", "no Group", "base", "no Base", "base"}

	var cache gateCache
	ctx := context.Background()
	translated := 0
	for _, text := range texts {
		rq, err := frontend.ParseCypher(frontend.NewContext(), text)
		if err != nil {
			continue
		}
		question := gateQuestion{allShortest: strings.Contains(strings.ToLower(text), "allshortestpaths"), columns: 1}
		for _, name := range order {
			view := views[name]
			want, _ := translateForVerdict(ctx, cypher.Copy(rq), view, d, textTranslationOptions(d), question)
			for pass := 0; pass < 2; pass++ {
				if got := cache.gateVerdictFor(ctx, text, rq, view, d, question); !reflect.DeepEqual(got, want) {
					t.Fatalf("%s, pass %d: cached verdict %+v, a fresh translation gives %+v\nquery: %s", name, pass, got, want, text)
				}
			}
			if want.translated {
				translated++
			}
		}
	}
	if translated == 0 {
		t.Fatal("no pre-built query translated: the comparison is vacuous")
	}
}

// TestGateVerdictCacheFollowsTheOptimizerSetting: under dialect.Legacy the
// translation follows the pg driver's optimizer setting, which can change
// at run time, so the setting is part of the key and each verdict is the
// one a fresh translation under the current setting gives.
func TestGateVerdictCacheFollowsTheOptimizerSetting(t *testing.T) {
	texts := prebuiltTexts(t)
	view := corpusKindView(t, texts, 1, "")
	previous := pg.SetOptimizedTranslation(true)
	t.Cleanup(func() { pg.SetOptimizedTranslation(previous) })

	var cache gateCache
	ctx := context.Background()
	for _, setting := range []bool{true, false, true} {
		pg.SetOptimizedTranslation(setting)
		for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
			for _, text := range texts {
				rq, err := frontend.ParseCypher(frontend.NewContext(), text)
				if err != nil {
					continue
				}
				question := gateQuestion{allShortest: strings.Contains(strings.ToLower(text), "allshortestpaths"), columns: 1}
				want, _ := translateForVerdict(ctx, cypher.Copy(rq), view, d, textTranslationOptions(d), question)
				if got := cache.gateVerdictFor(ctx, text, rq, view, d, question); !reflect.DeepEqual(got, want) {
					t.Fatalf("optimizer %v, %v: cached verdict %+v, a fresh translation gives %+v\nquery: %s", setting, d, got, want, text)
				}
			}
		}
	}
}

// TestGateVerdictCacheChecksTheQuestion: an entry answers only the
// question it was translated for; a different one translates afresh.
func TestGateVerdictCacheChecksTheQuestion(t *testing.T) {
	if graphtest.TestDialect() != dialect.V1 {
		t.Skip("column names and ORDER BY checks are read under dawgs v1.0 only")
	}
	b := snapshot.NewBuilder(1)
	b.SetKinds(map[snapshot.KindID]string{1: "G"})
	snap, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	view := snapshot.NewView(snap)
	const text = `MATCH (g:G) RETURN g.v AS g ORDER BY g`
	rq, err := frontend.ParseCypher(frontend.NewContext(), text)
	if err != nil {
		t.Fatalf("ParseCypher: %v", err)
	}
	var cache gateCache
	ctx := context.Background()
	for _, question := range []gateQuestion{
		{columns: 1, sortItems: 1, orderChecks: []interpret.OrderAliasCheck{{Index: 0, Column: "g"}}},
		{columns: 2, sortItems: 1},
		{columns: 1, sortItems: 1, orderChecks: []interpret.OrderAliasCheck{{Index: 0, Column: "h"}}},
		{columns: 1, sortItems: 2, orderChecks: []interpret.OrderAliasCheck{{Index: 0, Column: "g"}}},
		{columns: 1, sortItems: 1, orderChecks: []interpret.OrderAliasCheck{{Index: 0, Column: "g"}}},
	} {
		want, _ := translateForVerdict(ctx, cypher.Copy(rq), view, dialect.V1, textTranslationOptions(dialect.V1), question)
		if got := cache.gateVerdictFor(ctx, text, rq, view, dialect.V1, question); !reflect.DeepEqual(got, want) {
			t.Fatalf("%+v: cached verdict %+v, a fresh translation gives %+v", question, got, want)
		}
	}
}

// TestGateVerdictCacheKeepsUnregisteredEdgeKinds: a verdict reached with a
// relationship kind the View does not hold is reused for that question alone,
// whatever its caller does with the names afterwards, and not once the View
// holds the kind.
func TestGateVerdictCacheKeepsUnregisteredEdgeKinds(t *testing.T) {
	viewOf := func(kinds map[snapshot.KindID]string) *snapshot.View {
		t.Helper()
		b := snapshot.NewBuilder(1)
		b.SetKinds(kinds)
		snap, err := b.Build()
		if err != nil {
			t.Fatalf("Build: %v", err)
		}
		return snapshot.NewView(snap)
	}
	before := viewOf(map[snapshot.KindID]string{1: "R"})
	after := viewOf(map[snapshot.KindID]string{1: "R", 2: "Missing"})
	const text = `MATCH ()-[r:R|Missing]->() RETURN r`
	rq, err := frontend.ParseCypher(frontend.NewContext(), text)
	if err != nil {
		t.Fatalf("ParseCypher: %v", err)
	}
	var cache gateCache
	ctx := context.Background()
	key := gateKey{text: text, dialect: dialect.V1, graphID: int32(before.Base().GraphID), optimizerMode: textTranslationOptions(dialect.V1).OptimizerMode}
	question := func() gateQuestion {
		return gateQuestion{columns: 1, unregisteredEdgeKinds: []string{"Missing"}}
	}

	asked := question()
	cache.gateVerdictFor(ctx, text, rq, before, dialect.V1, asked)
	asked.unregisteredEdgeKinds[0] = "Changed"
	if _, hit := cache.lookup(key, question(), before.Kinds()); !hit {
		t.Error("the verdict is not reused after its caller changed the names it passed")
	}
	if _, hit := cache.lookup(key, question(), after.Kinds()); hit {
		t.Error("the verdict is reused on a View that holds the kind")
	}
}

// TestGateVerdictCacheIsBounded: the cache never holds more than
// maxGateCacheEntries verdicts, nor one for a text longer than
// maxGateCacheTextBytes, and a caller changing the column names it got does
// not change the cached ones.
func TestGateVerdictCacheIsBounded(t *testing.T) {
	b := snapshot.NewBuilder(1)
	b.SetKinds(map[snapshot.KindID]string{1: "G"})
	snap, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	view := snapshot.NewView(snap)
	var cache gateCache
	ctx := context.Background()
	d := graphtest.TestDialect()
	for i := 0; i < maxGateCacheEntries+50; i++ {
		text := fmt.Sprintf("MATCH (g:G) RETURN g.v%d AS v", i)
		rq, err := frontend.ParseCypher(frontend.NewContext(), text)
		if err != nil {
			t.Fatalf("ParseCypher: %v", err)
		}
		cache.gateVerdictFor(ctx, text, rq, view, d, gateQuestion{columns: 1})
	}
	if n := cache.len(); n != maxGateCacheEntries {
		t.Fatalf("cache holds %d verdicts, want %d", n, maxGateCacheEntries)
	}

	long := "MATCH (g:G) WHERE g.name = '" + strings.Repeat("x", maxGateCacheTextBytes) + "' RETURN g"
	rq, err := frontend.ParseCypher(frontend.NewContext(), long)
	if err != nil {
		t.Fatalf("ParseCypher: %v", err)
	}
	var fresh gateCache
	fresh.gateVerdictFor(ctx, long, rq, view, d, gateQuestion{columns: 1})
	if n := fresh.len(); n != 0 {
		t.Fatalf("a %d-byte text was cached", len(long))
	}

	if d == dialect.V1 {
		const text = `MATCH (g:G) RETURN g.v AS v`
		rq, err := frontend.ParseCypher(frontend.NewContext(), text)
		if err != nil {
			t.Fatalf("ParseCypher: %v", err)
		}
		first := fresh.gateVerdictFor(ctx, text, rq, view, d, gateQuestion{columns: 1})
		first.columnNames[0] = "changed"
		if again := fresh.gateVerdictFor(ctx, text, rq, view, d, gateQuestion{columns: 1}); again.columnNames[0] != "v" {
			t.Fatalf("cached column names changed with a caller's copy: %v", again.columnNames)
		}
	}
}

// TestGateVerdictCacheIsSafeForConcurrentUse runs many readers over a
// small set of texts at once (meaningful under -race).
func TestGateVerdictCacheIsSafeForConcurrentUse(t *testing.T) {
	texts := prebuiltTexts(t)[:20]
	view := corpusKindView(t, texts, 1, "")
	d := graphtest.TestDialect()
	var cache gateCache
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 3; i++ {
				for _, text := range texts {
					rq, err := frontend.ParseCypher(frontend.NewContext(), text)
					if err != nil {
						continue
					}
					cache.gateVerdictFor(context.Background(), text, rq, view, d, gateQuestion{columns: 1})
				}
			}
		}()
	}
	wg.Wait()
}

// TestGateVerdictReadsTheOptimizerSettingOnce: under dialect.Legacy the key
// and the translation must both come from one read of the pg driver's
// optimizer setting. Read twice, a SetOptimizedTranslation landing between
// the reads would file a verdict translated under one setting under the key
// of the other. The setting here flips on every read; one read per miss, and
// the entry's key names the mode the translation ran with.
func TestGateVerdictReadsTheOptimizerSettingOnce(t *testing.T) {
	reads := 0
	previous := optimizedTranslationEnabled
	optimizedTranslationEnabled = func() bool {
		reads++
		return reads%2 == 1
	}
	t.Cleanup(func() { optimizedTranslationEnabled = previous })

	b := snapshot.NewBuilder(1)
	b.SetKinds(map[snapshot.KindID]string{1: "User"})
	snap, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	view := snapshot.NewView(snap)
	const text = `MATCH (n:User) RETURN count(n)`
	rq, err := frontend.ParseCypher(frontend.NewContext(), text)
	if err != nil {
		t.Fatalf("ParseCypher: %v", err)
	}
	var cache gateCache
	cache.gateVerdictFor(context.Background(), text, rq, view, dialect.Legacy, gateQuestion{columns: 1})
	if reads != 1 {
		t.Fatalf("one miss read the optimizer setting %d times, want 1", reads)
	}
	if cache.len() != 1 {
		t.Fatalf("cache holds %d verdicts, want 1", cache.len())
	}
	entry := cache.recency.Front().Value.(*gateEntry)
	if want := textTranslationOptionsFor(dialect.Legacy, true).OptimizerMode; entry.key.optimizerMode != want {
		t.Fatalf("entry keyed under optimizer mode %v, the translation ran under %v", entry.key.optimizerMode, want)
	}
}
