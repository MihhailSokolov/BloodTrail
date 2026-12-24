// SPDX-License-Identifier: Apache-2.0

package main

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// query is one Cypher query to translate.
type query struct {
	Cypher string         `json:"cypher"`
	Params map[string]any `json:"params,omitempty"`
}

// cypherStart matches text that begins like a Cypher query. English that does too ("return the
// ...") fails to parse under both versions and compares equal, so a loose match costs nothing.
var cypherStart = regexp.MustCompile(`(?is)^\s*(optional\s+match|match|with|unwind|return|call|create|merge|detach\s+delete|delete)\b`)

// collector gathers distinct queries in the order they are found.
type collector struct {
	queries []query
	seen    map[string]bool
}

func (c *collector) add(text string, params map[string]any) {
	text = strings.TrimSpace(text)
	if !cypherStart.MatchString(text) {
		return
	}
	if len(params) == 0 {
		params = nil
	}
	key, err := json.Marshal(query{text, params})
	if err != nil || c.seen[string(key)] {
		return
	}
	c.seen[string(key)] = true
	c.queries = append(c.queries, query{text, params})
}

// extract returns the distinct queries under dirs, in file order: string literals of Go files,
// strings of JSON files (dawgs' integration cases, whose templates are expanded, and the pre-built
// queries), and the "case:" comments of dawgs' translation_cases/*.sql.
func extract(dirs []string) ([]query, error) {
	c := &collector{seen: map[string]bool{}}
	for _, dir := range dirs {
		err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				// .git, .build, .claude and the like hold other copies of the sources.
				if path != dir && strings.HasPrefix(d.Name(), ".") {
					return filepath.SkipDir
				}
				return nil
			}
			var read func([]byte)
			switch filepath.Ext(path) {
			case ".go":
				read = c.fromGo
			case ".json":
				read = c.fromJSON
			case ".sql":
				read = c.fromSQL
			default:
				return nil
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			read(raw)
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return c.queries, nil
}

// fromGo adds every string literal, joined ones ("a" + "b") as one.
func (c *collector) fromGo(raw []byte) {
	file, err := parser.ParseFile(token.NewFileSet(), "", raw, parser.SkipObjectResolution)
	if err != nil {
		return
	}
	ast.Inspect(file, func(n ast.Node) bool {
		if expr, ok := n.(ast.Expr); ok {
			if text, ok := literal(expr); ok {
				c.add(text, nil)
				return false
			}
		}
		return true
	})
}

func literal(expr ast.Expr) (string, bool) {
	switch x := expr.(type) {
	case *ast.BasicLit:
		if x.Kind != token.STRING {
			return "", false
		}
		text, err := strconv.Unquote(x.Value)
		return text, err == nil
	case *ast.ParenExpr:
		return literal(x.X)
	case *ast.BinaryExpr:
		if x.Op != token.ADD {
			return "", false
		}
		left, okLeft := literal(x.X)
		right, okRight := literal(x.Y)
		return left + right, okLeft && okRight
	}
	return "", false
}

func (c *collector) fromJSON(raw []byte) {
	var value any
	if json.Unmarshal(raw, &value) == nil {
		c.walkJSON(value)
	}
}

// walkJSON adds every string in value, with the "params" beside it. An object with a "template"
// and "variants" is dawgs' form for a family of cases: the template once per variant, with each
// {{name}} replaced from the variant's "vars".
func (c *collector) walkJSON(value any) {
	switch x := value.(type) {
	case string:
		c.add(x, nil)
	case []any:
		for _, element := range x {
			c.walkJSON(element)
		}
	case map[string]any:
		params, _ := x["params"].(map[string]any)
		template, isTemplate := x["template"].(string)
		variants, _ := x["variants"].([]any)
		if isTemplate {
			for _, v := range variants {
				variant, _ := v.(map[string]any)
				vars, _ := variant["vars"].(map[string]any)
				own, _ := variant["params"].(map[string]any)
				if text := render(template, vars); !strings.Contains(text, "{{") {
					c.add(text, merged(params, own))
				}
			}
		}
		for _, key := range sortedKeys(x) {
			if text, ok := x[key].(string); ok {
				if key != "template" {
					c.add(text, params)
				}
				continue
			}
			c.walkJSON(x[key])
		}
	}
}

func render(template string, vars map[string]any) string {
	for _, name := range sortedKeys(vars) {
		if text, ok := vars[name].(string); ok {
			template = strings.ReplaceAll(template, "{{"+name+"}}", text)
		}
	}
	return template
}

func merged(a, b map[string]any) map[string]any {
	out := make(map[string]any, len(a)+len(b))
	for k, v := range a {
		out[k] = v
	}
	for k, v := range b {
		out[k] = v
	}
	return out
}

func sortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// fromSQL reads the way dawgs loads its own translation cases: a "-- case: <cypher>" comment, an
// optional "-- cypher_params: <json>" one, and the expected SQL up to a line ending in ";".
func (c *collector) fromSQL(raw []byte) {
	var (
		text   string
		params map[string]any
	)
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		comment, isComment := strings.CutPrefix(line, "--")
		if isComment {
			comment = strings.TrimSpace(comment)
			if rest, ok := cutPrefixFold(comment, "case:"); ok {
				text, params = strings.TrimSpace(rest), nil
			} else if rest, ok := cutPrefixFold(comment, "cypher_params:"); ok {
				_ = json.Unmarshal([]byte(rest), &params)
			}
			continue
		}
		statement, _, _ := strings.Cut(line, "--")
		if text != "" && strings.HasSuffix(strings.TrimSpace(statement), ";") {
			c.add(text, params)
			text, params = "", nil
		}
	}
}

func cutPrefixFold(s, prefix string) (string, bool) {
	if len(s) < len(prefix) || !strings.EqualFold(s[:len(prefix)], prefix) {
		return s, false
	}
	return s[len(prefix):], true
}
