// SPDX-License-Identifier: Apache-2.0

package main

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
)

// translation is one query under one dawgs version, as TestDumpTranslations
// (internal/engine/translation_dump_test.go) writes it.
type translation struct {
	Dawgs  string         `json:"dawgs"`
	Cypher string         `json:"cypher"`
	Params map[string]any `json:"params,omitempty"`
	// SQL is empty when dawgs refuses the query, and Err then says why.
	SQL string `json:"sql,omitempty"`
	Err string `json:"err,omitempty"`
	// Served is whether the engine answers the query itself.
	Served bool `json:"served"`
}

func (tr translation) key() string {
	raw, _ := json.Marshal(query{tr.Cypher, tr.Params}) // decoded from JSON, so it encodes
	return string(raw)
}

// difference is a query the two versions treat differently.
type difference struct {
	old, new translation
}

// maxListed bounds the queries listed by text alone; every one the engine serves is shown.
const maxListed = 40

// compare writes a Markdown report on two dumps of the same queries. Its last section is the one to
// act on: queries the engine answers whose SQL the new version writes differently. It is last
// because it is the only one without a bound, so that a report cut to fit an issue keeps the others.
// changed is a section of its own, on the source files that changed, or empty.
func compare(out io.Writer, old, new []translation, changed string) error {
	if len(old) == 0 || len(old) != len(new) {
		return fmt.Errorf("the dumps hold %d and %d queries, not the same ones", len(old), len(new))
	}
	var review, declined, verdicts []difference
	served := 0
	for i := range old {
		if old[i].key() != new[i].key() {
			return fmt.Errorf("query %d is %q in one dump and %q in the other", i+1, old[i].Cypher, new[i].Cypher)
		}
		d := difference{old[i], new[i]}
		if d.new.Served {
			served++
		}
		switch changed := d.old.SQL != d.new.SQL || (d.old.Err == "") != (d.new.Err == ""); {
		case changed && d.new.Served:
			review = append(review, d)
		case changed:
			declined = append(declined, d)
		}
		if d.old.Served != d.new.Served {
			verdicts = append(verdicts, d)
		}
	}
	if served == 0 {
		return fmt.Errorf("the engine answers none of the %d queries under dawgs %s, so the comparison shows nothing (is the version listed in versions.txt?)", len(new), new[0].Dawgs)
	}

	var b strings.Builder
	fmt.Fprintf(&b, "%d queries translated by dawgs %s and %s; the engine answers %d of them itself.\n\n", len(new), old[0].Dawgs, new[0].Dawgs, served)
	fmt.Fprintf(&b, "- **%d** that it answers are translated differently.%s\n", len(review), ifAny(review, " **Read these below before merging:** if PostgreSQL's answer changed, the engine's is now wrong."))
	fmt.Fprintf(&b, "- **%d** that it leaves to PostgreSQL are translated differently, which cannot make an answer wrong.\n", len(declined))
	fmt.Fprintf(&b, "- **%d** are answered under one version and left to PostgreSQL under the other.\n", len(verdicts))

	list := func(title string, ds []difference, note func(difference) string) {
		if len(ds) == 0 {
			return
		}
		fmt.Fprintf(&b, "\n#### %s\n\n", title)
		for i, d := range ds {
			if i == maxListed {
				fmt.Fprintf(&b, "- and %d more\n", len(ds)-i)
				break
			}
			fmt.Fprintf(&b, "- %s`%s`\n", note(d), strings.ReplaceAll(strings.Join(strings.Fields(d.new.Cypher), " "), "`", "'"))
		}
	}
	list("Answered under one version only", verdicts, func(d difference) string {
		if d.new.Served {
			return "now answered: "
		}
		return "now left to PostgreSQL: "
	})
	if changed != "" {
		b.WriteString("\n" + changed)
	}
	list("Left to PostgreSQL, translated differently", declined, func(d difference) string {
		switch {
		case d.old.Err != "" && d.new.Err == "":
			return "now translates: "
		case d.old.Err == "" && d.new.Err != "":
			return "no longer translates: "
		}
		return ""
	})
	if len(review) > 0 {
		b.WriteString("\n#### Answered by the engine, translated differently\n")
		for _, d := range review {
			oldSQL, newSQL := focus(orError(d.old), orError(d.new))
			fmt.Fprintf(&b, "\n```cypher\n%s\n```\n```diff\n- %s\n+ %s\n```\n", fenced(d.new.Cypher), fenced(oldSQL), fenced(newSQL))
		}
	}
	_, err := io.WriteString(out, b.String())
	return err
}

func ifAny(ds []difference, text string) string {
	if len(ds) == 0 {
		return ""
	}
	return text
}

func orError(tr translation) string {
	if tr.Err != "" {
		return "error: " + tr.Err
	}
	return tr.SQL
}

// fenced keeps text inside the code fence it is written to.
func fenced(text string) string { return strings.ReplaceAll(text, "```", "'''") }

// focus cuts what a and b share at either end down to some context, since the SQL is one line of
// thousands of characters that often differ in a few.
func focus(a, b string) (string, string) {
	const context = 80
	start := 0
	for start < len(a) && start < len(b) && a[start] == b[start] {
		start++
	}
	end := 0
	for end < len(a)-start && end < len(b)-start && a[len(a)-1-end] == b[len(b)-1-end] {
		end++
	}
	cut := func(s string) string {
		from, to := max(0, start-context), min(len(s), len(s)-end+context)
		out := strings.ToValidUTF8(s[from:to], "")
		if from > 0 {
			out = "…" + out
		}
		if to < len(s) {
			out += "…"
		}
		return out
	}
	return cut(a), cut(b)
}
