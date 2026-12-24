// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func write(t *testing.T, dir, name, text string) {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestExtractFindsQueriesInEveryFormat(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "a.go", "package a\n\nconst q = \"MATCH (n) \" +\n\t(`RETURN n`)\n\nvar notAQuery, broken = \"matchless\", \"MATCH (n:\" + kind\n")
	write(t, dir, "b.json", `{
		"cases": [{"name": "one", "cypher": "MATCH (n) WHERE n.x = $x RETURN n", "params": {"x": 1}}],
		"family": {
			"template": "MATCH (n:{{kind}}) RETURN n", "params": {"a": 1},
			"variants": [
				{"vars": {"kind": "A"}},
				{"vars": {"kind": "B"}, "params": {"b": 2}},
				{"vars": {"other": "C"}}
			]
		}
	}`)
	write(t, dir, "c.sql", strings.Join([]string{
		"-- Copyright",
		"-- case: match (s) return s",
		"select 1 -- a comment;",
		"from node;",
		"",
		"-- CASE: match (s) where s.x = $x return s",
		`-- cypher_params: {"x": "y"}`,
		"select 2;",
		"",
		"select 3;",
	}, "\n"))
	write(t, dir, "d.txt", "MATCH (ignored) RETURN ignored")
	write(t, dir, "e.go", "package a\n\nconst again = `MATCH (n) RETURN n`\n")
	write(t, dir, ".build/f.go", "package a\n\nconst q = `MATCH (hidden) RETURN hidden`\n")

	got, err := extract([]string{dir})
	if err != nil {
		t.Fatal(err)
	}
	want := []query{
		{Cypher: "MATCH (n) RETURN n"},
		// A string joined with a value the source does not hold is not a whole query, but its
		// literal part is still read; dawgs refuses it under both versions.
		{Cypher: "MATCH (n:"},
		{Cypher: "MATCH (n) WHERE n.x = $x RETURN n", Params: map[string]any{"x": 1.0}},
		{Cypher: "MATCH (n:A) RETURN n", Params: map[string]any{"a": 1.0}},
		{Cypher: "MATCH (n:B) RETURN n", Params: map[string]any{"a": 1.0, "b": 2.0}},
		{Cypher: "match (s) return s"},
		{Cypher: "match (s) where s.x = $x return s", Params: map[string]any{"x": "y"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("extract:\n got %v\nwant %v", got, want)
	}
}

func TestExtractReadsAHiddenDirectoryItIsGiven(t *testing.T) {
	dir := filepath.Join(t.TempDir(), ".mod")
	write(t, dir, "a.go", "package a\n\nconst q = `MATCH (n) RETURN n`\n")
	got, err := extract([]string{dir})
	if err != nil || len(got) != 1 {
		t.Fatalf("extract = %v, %v, want one query", got, err)
	}
}

func dump(version string, entries ...translation) []translation {
	out := make([]translation, len(entries))
	for i, tr := range entries {
		tr.Dawgs = version
		out[i] = tr
	}
	return out
}

func TestCompareSeparatesWhatTheEngineAnswers(t *testing.T) {
	long := strings.Repeat("x", 500)
	old := dump("v1.0.0",
		translation{Cypher: "MATCH (same) RETURN same", SQL: "select 1", Served: true},
		translation{Cypher: "MATCH (served) RETURN served", SQL: long + " old " + long, Served: true},
		translation{Cypher: "MATCH (declined) RETURN declined", SQL: "select 3"},
		translation{Cypher: "MATCH (verdict) RETURN verdict", SQL: "select 4", Served: true},
		translation{Cypher: "MATCH (fixed) RETURN fixed", Err: "unsupported"},
		translation{Cypher: "MATCH (reworded) RETURN reworded", Err: "one wording"},
	)
	new := dump("v1.0.1",
		translation{Cypher: "MATCH (same) RETURN same", SQL: "select 1", Served: true},
		translation{Cypher: "MATCH (served) RETURN served", SQL: long + " new " + long, Served: true},
		translation{Cypher: "MATCH (declined) RETURN declined", SQL: "select 33"},
		translation{Cypher: "MATCH (verdict) RETURN verdict", SQL: "select 4"},
		translation{Cypher: "MATCH (fixed) RETURN fixed", SQL: "select 5"},
		translation{Cypher: "MATCH (reworded) RETURN reworded", Err: "another wording"},
	)
	var out bytes.Buffer
	if err := compare(&out, old, new, "#### Files that changed\n\n- changed `a.go`\n"); err != nil {
		t.Fatal(err)
	}
	report := out.String()
	// The queries to review can fill megabytes, and whoever shows the report cuts it at the end.
	at := -1
	for _, section := range []string{
		"6 queries translated by",
		"\n#### Answered under one version only\n",
		"\n#### Files that changed\n\n- changed `a.go`\n",
		"\n#### Left to PostgreSQL, translated differently\n",
		"\n#### Answered by the engine, translated differently\n",
	} {
		next := strings.Index(report, section)
		if next <= at {
			t.Errorf("section %q is at %d, want it after %d", section, next, at)
		}
		at = next
	}
	for _, want := range []string{
		"6 queries translated by dawgs v1.0.0 and v1.0.1; the engine answers 2 of them itself.",
		"- **1** that it answers are translated differently. **Read these below before merging:**",
		"- **2** that it leaves to PostgreSQL are translated differently",
		"- **1** are answered under one version and left to PostgreSQL under the other.",
		"```cypher\nMATCH (served) RETURN served\n```",
		"- now left to PostgreSQL: `MATCH (verdict) RETURN verdict`",
		"- now translates: `MATCH (fixed) RETURN fixed`",
		"- `MATCH (declined) RETURN declined`",
	} {
		if !strings.Contains(report, want) {
			t.Errorf("the report lacks %q", want)
		}
	}
	for _, not := range []string{"(same)", "(reworded)", long} {
		if strings.Contains(report, not) {
			t.Errorf("the report holds %.40q, which did not change", not)
		}
	}
	if t.Failed() {
		t.Log(report)
	}
}

func TestCompareWithNothingToReview(t *testing.T) {
	same := translation{Cypher: "MATCH (n) RETURN n", SQL: "select 1", Served: true}
	var out bytes.Buffer
	if err := compare(&out, dump("v1", same), dump("v2", same), ""); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "Read these") || strings.Contains(out.String(), "####") {
		t.Errorf("a report on no difference asks for a review:\n%s", out.String())
	}
}

// A comparison that compared nothing must not read as one that found nothing.
func TestCompareRefusesDumpsThatShowNothing(t *testing.T) {
	served := translation{Cypher: "MATCH (n) RETURN n", SQL: "select 1", Served: true}
	declined := translation{Cypher: "MATCH (n) RETURN n", SQL: "select 1"}
	other := translation{Cypher: "MATCH (m) RETURN m", SQL: "select 1", Served: true}
	for name, dumps := range map[string][2][]translation{
		"empty":               {nil, nil},
		"different lengths":   {dump("v1", served), dump("v2", served, other)},
		"different queries":   {dump("v1", served), dump("v2", other)},
		"engine answers none": {dump("v1", served), dump("v2", declined)},
	} {
		if err := compare(&bytes.Buffer{}, dumps[0], dumps[1], ""); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

func TestFocusKeepsTheDifference(t *testing.T) {
	pad := strings.Repeat("é", 200) // two bytes each, so a cut can fall inside one
	a, b := focus(pad+"old"+pad, pad+"new"+pad)
	for text, want := range map[string]string{a: "old", b: "new"} {
		if !strings.Contains(text, want) || !strings.HasPrefix(text, "…") || !strings.HasSuffix(text, "…") {
			t.Errorf("focus = %q, want %q in the middle of a cut text", text, want)
		}
		if strings.ToValidUTF8(text, "?") != text {
			t.Errorf("focus cut a character: %q", text)
		}
		if len(text) > 400 {
			t.Errorf("focus left %d bytes", len(text))
		}
	}
	if a, b := focus("select 1", "select 12"); a != "select 1" || b != "select 12" {
		t.Errorf("focus = %q, %q, want short texts whole", a, b)
	}
}

func TestRunExtractFailsWithoutAQuery(t *testing.T) {
	if err := run([]string{"extract", t.TempDir()}, &bytes.Buffer{}); err == nil {
		t.Error("no error for a directory without a query")
	}
	if err := run([]string{"compare", "old", "new"}, &bytes.Buffer{}); err == nil {
		t.Error("no error for a comparison without the changed files")
	}
	if err := run([]string{"nonsense"}, &bytes.Buffer{}); err == nil {
		t.Error("no error for an unknown command")
	}
}
