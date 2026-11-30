// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"reflect"
	"strings"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// keysLongProperty is a property name whose implicit v1.0 column name,
// "n." plus the name, is 66 bytes: PostgreSQL keeps the first 63.
const keysLongProperty = "averyveryveryveryveryveryveryveryveryveryveryverylongpropertyname"

// keysLongAlias is a 70-byte alias: PostgreSQL keeps the first 63.
var keysLongAlias = "Long" + strings.Repeat("a", 66)

// TestProjectionKeysV1 pins the column names each dialect reports for a
// RETURN item. dawgs v0.x writes an alias unquoted, so PostgreSQL folds it
// to lower case, and writes an unaliased property lookup or aggregate with
// no alias at all, which PostgreSQL names `?column?` or after the
// function; the planner declines the unaliased shapes it cannot name that
// way. dawgs v1.0 aliases every item: an explicit alias quoted where
// folding would change it, and an unaliased item by its own Cypher text
// (translateProjectionItem, translate/projection.go). A nil expectation
// means the dialect's planner declines the query.
//
// Function calls and the aggregates here are named as dawgs' Cypher emitter
// writes them; float literals are left out, since the emitter of dawgs
// v0.x, which a Legacy build links, writes `2.0` as `2`.
func TestProjectionKeysV1(t *testing.T) {
	snap := buildExecSnapshot(t,
		map[snapshot.KindID]string{1: "V"},
		[]execNodeSpec{{id: 1, kinds: []snapshot.KindID{1}, props: map[string]any{
			"name": "a", "objectid": "o", "x": float64(0), "l": []any{float64(1), float64(2)}, keysLongProperty: "v",
		}}},
		nil)

	for _, tc := range []struct {
		query      string
		wantV1     []string
		wantLegacy []string
	}{
		{`MATCH (n:V) RETURN n.name`, []string{"n.name"}, []string{"?column?"}},
		{`MATCH (n:V) RETURN n.name, n.objectid`, []string{"n.name", "n.objectid"}, []string{"?column?", "?column?"}},
		{`MATCH (n:V) RETURN (n.name)`, []string{"(n.name)"}, []string{"?column?"}},
		{`MATCH (n:V) RETURN n.name AS Total`, []string{"Total"}, []string{"total"}},
		{`MATCH (n:V) RETURN n.name AS total`, []string{"total"}, []string{"total"}},
		{`MATCH (n:V) WHERE n.name = 'a' RETURN count(n)`, []string{"count(n)"}, []string{"count"}},
		{`MATCH (n:V) WHERE n.name = 'a' RETURN COUNT(n)`, []string{"COUNT(n)"}, []string{"count"}},
		{`MATCH (n:V) RETURN count(DISTINCT n)`, []string{"count(distinct n)"}, []string{"count"}},
		{`MATCH (n:V) RETURN count(n) AS Total`, []string{"Total"}, []string{"total"}},
		{`MATCH (n:V) RETURN n.name, count(n)`, []string{"n.name", "count(n)"}, []string{"?column?", "count"}},
		{`MATCH (n:V) RETURN n, count(*)`, []string{"n", "count(*)"}, []string{"n", "count"}},
		{`MATCH (n:V) RETURN n`, []string{"n"}, []string{"n"}},
		{`MATCH (N:V) RETURN N`, []string{"N"}, []string{"n"}},
		{`MATCH (n:V) RETURN n AS Foo`, []string{"Foo"}, []string{"foo"}},
		{`MATCH (n:V) RETURN id(n)`, []string{"id(n)"}, nil},
		{`MATCH (n:V) RETURN id(n) AS i`, []string{"i"}, []string{"i"}},
		{`MATCH (n:V) RETURN size(n.l)`, []string{"size(n.l)"}, nil},
		{`MATCH (n:V) RETURN size(n.l) AS s`, []string{"s"}, []string{"s"}},
		{`MATCH (n:V) RETURN toLower(n.name)`, []string{"toLower(n.name)"}, nil},
		{`MATCH (n:V) RETURN coalesce(n.x, 'none')`, []string{"coalesce(n.x, 'none')"}, nil},
		{`MATCH (n:V) RETURN 'lit'`, []string{"'lit'"}, nil},
		// A backticked alias reaches PostgreSQL with its backticks under
		// v0.x, a syntax error; v1.0 decodes it into a quoted identifier.
		{"MATCH (n:V) RETURN n.name AS `object id`", []string{"object id"}, nil},
		{"MATCH (n:V) RETURN n.name AS `object``id`", []string{"object`id"}, nil},
		{"MATCH (n:V) RETURN n.name AS `select`", []string{"select"}, nil},
		// PostgreSQL truncates an identifier to 63 bytes, an alias written
		// by either dialect included.
		{`MATCH (n:V) RETURN n.` + keysLongProperty, []string{("n." + keysLongProperty)[:63]}, []string{"?column?"}},
		{`MATCH (n:V) RETURN n.name AS ` + keysLongAlias, []string{keysLongAlias[:63]}, []string{strings.ToLower(keysLongAlias[:63])}},
		{`MATCH (` + keysLongAlias + `:V) RETURN ` + keysLongAlias, []string{keysLongAlias[:63]}, []string{strings.ToLower(keysLongAlias[:63])}},
		{`MATCH (n:V) RETURN count(n) AS ` + keysLongAlias, []string{keysLongAlias[:63]}, []string{strings.ToLower(keysLongAlias[:63])}},
		{`MATCH (n:V) WITH count(n) AS ` + keysLongAlias + ` RETURN ` + keysLongAlias, []string{keysLongAlias[:63]}, []string{strings.ToLower(keysLongAlias[:63])}},
	} {
		for _, d := range []dialect.Dialect{dialect.V1, dialect.Legacy} {
			want := tc.wantLegacy
			if d == dialect.V1 {
				want = tc.wantV1
			}
			t.Run(d.String()+"/"+tc.query, func(t *testing.T) {
				rq, err := frontend.ParseCypher(frontend.NewContext(), tc.query)
				if err != nil {
					t.Fatalf("ParseCypher: %v", err)
				}
				q, ok := Plan(rq, snap, d)
				if want == nil {
					if ok {
						t.Fatalf("planned with keys %v, want a decline", projectionKeys(q.Returning, d))
					}
					return
				}
				if !ok {
					t.Fatalf("Plan declined, want keys %v", want)
				}
				if got := projectionKeys(q.Returning, d); !reflect.DeepEqual(got, want) {
					t.Fatalf("projectionKeys = %q, want %q", got, want)
				}
				rs, err := Execute(&Env{Dialect: d, Snap: snap, CaseMapping: CaseMappingUnicode}, q, generousBudget)
				if err != nil {
					t.Fatalf("Execute: %v", err)
				}
				if !reflect.DeepEqual(rs.Keys, want) {
					t.Fatalf("ResultSet.Keys = %q, want %q", rs.Keys, want)
				}
			})
		}
	}
}

// TestPGColumnNameV1 pins how an alias dawgs v1.0 writes becomes the name
// PostgreSQL reports. dawgs' formatIdentifier (pgsql/format/format.go)
// decodes an alias that is one backticked Cypher name and quotes any alias
// whose spelling folding would change, so PostgreSQL keeps it verbatim;
// PostgreSQL then truncates an identifier to 63 bytes, at a character
// boundary. An alias that would be a syntax error there -- empty, or a bare
// `*` -- is refused, as is text that is not UTF-8.
func TestPGColumnNameV1(t *testing.T) {
	long := strings.Repeat("a", 62)
	for _, tc := range []struct {
		alias string
		want  string
		ok    bool
	}{
		{"n.name", "n.name", true},
		{"Total", "Total", true},
		{"object_id", "object_id", true},
		{"count(distinct n)", "count(distinct n)", true},
		{"coalesce(n.x, 'none')", "coalesce(n.x, 'none')", true},
		{"`object id`", "object id", true},
		{"`object``id`", "object`id", true},
		{"`object\"id`", `object"id`, true},
		{"`select`", "select", true},
		{"`*`", "*", true},
		{"`étiquette`", "étiquette", true},
		// Two backticked names joined by an operator are not one name, so
		// dawgs quotes the text as it stands.
		{"`a` + `b`", "`a` + `b`", true},
		{"n.`odd name`", "n.`odd name`", true},
		{long + "b", long + "b", true},
		{long + "bc", long + "b", true},
		// A two-byte character straddling byte 63 is dropped whole.
		{long + "bé", long + "b", true},
		{long + "é", long, true},
		{"", "", false},
		{"``", "", false},
		{"*", "", false},
		{"\xff", "", false},
	} {
		got, ok := PGColumnNameV1(tc.alias)
		if got != tc.want || ok != tc.ok {
			t.Errorf("PGColumnNameV1(%q) = (%q, %v), want (%q, %v)", tc.alias, got, ok, tc.want, tc.ok)
		}
	}
}

// TestPGColumnName pins how an alias dawgs v0.x writes, unquoted, becomes
// the name PostgreSQL reports: folded to lower case (ASCII only), then
// truncated to 63 bytes at a character boundary. A backticked alias, a
// syntax error there, is refused, as is text that is not UTF-8.
func TestPGColumnName(t *testing.T) {
	long := strings.Repeat("a", 62)
	for _, tc := range []struct {
		alias string
		want  string
		ok    bool
	}{
		{"total", "total", true},
		{"Total", "total", true},
		{"Étiquette", "Étiquette", true},
		{long + "b", long + "b", true},
		{long + "B", long + "b", true},
		{long + "bc", long + "b", true},
		{strings.ToUpper(long) + "BC", long + "b", true},
		// A two-byte character straddling byte 63 is dropped whole.
		{long + "é", long, true},
		{long + "bé", long + "b", true},
		{"`a`", "", false},
		{"\xff", "", false},
	} {
		got, ok := pgColumnName(tc.alias)
		if got != tc.want || ok != tc.ok {
			t.Errorf("pgColumnName(%q) = (%q, %v), want (%q, %v)", tc.alias, got, ok, tc.want, tc.ok)
		}
	}
}
