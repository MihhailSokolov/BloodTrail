// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/interpret"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// levelsPrebuilts are the shipped pre-built queries that used to decline
// `budget` on large graphs, read from the corpus so they track it: both
// "Shortest paths to Tier Zero / High Value targets" and "Shortest paths to
// systems trusted for unconstrained delegation" (the same text in both
// files).
func levelsPrebuilts(t *testing.T) []struct{ name, text string } {
	t.Helper()
	var out []struct{ name, text string }
	seen := map[string]bool{}
	for _, file := range []string{"agi", "agt"} {
		raw, err := os.ReadFile("../../testdata/prebuilt/" + file + ".json")
		if err != nil {
			t.Fatal(err)
		}
		var entries []struct{ Name, Query string }
		if err := json.Unmarshal(raw, &entries); err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if e.Name != "Shortest paths to Tier Zero / High Value targets" && e.Name != "Shortest paths to systems trusted for unconstrained delegation" {
				continue
			}
			text := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(e.Query), "LIMIT 1000"))
			if !strings.HasSuffix(text, "RETURN p") {
				t.Fatalf("%s/%s no longer ends in RETURN p LIMIT 1000: %q", file, e.Name, e.Query)
			}
			if seen[text] {
				continue
			}
			seen[text] = true
			out = append(out, struct{ name, text string }{file + "/" + e.Name, text})
		}
	}
	if len(out) != 3 {
		t.Fatalf("found %d distinct texts, want 3", len(out))
	}
	return out
}

var levelsKindList = regexp.MustCompile(`\[:([A-Za-z0-9_|]+)\*1\.\.\]`)

// levelsPath is one returned path: database ids of its nodes and edges.
type levelsPath struct {
	nodes, edges []graph.ID
	kinds        []string
}

func (p levelsPath) pair() string { return fmt.Sprintf("%d->%d", p.nodes[0], p.nodes[len(p.nodes)-1]) }
func (p levelsPath) hops() int    { return len(p.edges) }
func (p levelsPath) sig() string  { return fmt.Sprintf("%v|%v", p.nodes, p.edges) }

// readLevelsPaths maps every row of a single-path-column result.
func readLevelsPaths(result graph.Result) ([]levelsPath, error) {
	defer result.Close()
	var out []levelsPath
	for result.Next() {
		if keys := result.Keys(); len(keys) != 1 || keys[0] != "p" {
			return nil, fmt.Errorf("keys %v, want [p]", keys)
		}
		var path graph.Path
		if !result.Mapper().Map(result.Values()[0], &path) || len(path.Nodes) == 0 {
			return nil, fmt.Errorf("column did not map to a path: %#v", result.Values()[0])
		}
		var p levelsPath
		for _, n := range path.Nodes {
			p.nodes = append(p.nodes, n.ID)
		}
		for i, e := range path.Edges {
			if e.StartID != p.nodes[i] || e.EndID != p.nodes[i+1] {
				return nil, fmt.Errorf("edge %d does not join nodes %d and %d", e.ID, p.nodes[i], p.nodes[i+1])
			}
			p.edges = append(p.edges, e.ID)
			p.kinds = append(p.kinds, e.Kind.String())
		}
		out = append(out, p)
	}
	return out, result.Error()
}

// levelsFixture seeds the differential's graph. Every node may start a path;
// the targets are 25 Tag_Tier_Zero groups tagged admin_tier_0, three nodes
// tagged by property only and three by kind only (so the two Tier Zero
// variants differ), 30 computers trusted for unconstrained delegation, ten
// that are not, and five users that are (not computers). A 22-hop chain ends
// at a tier-zero group, past dawgs v0.x's 15-hop cap. Each node also holds a
// self-loop of an admitted kind now and then, and edges of a kind the
// queries do not admit.
//
// With ties false every node has exactly one admitted outgoing edge besides
// self-loops (a functional graph, two-cycles included), so every pair's
// shortest path is unique and the answers compare path for path. With ties
// true nodes get two or three, parallel edges of two admitted kinds
// included, so pairs have several shortest paths and the choice is free.
func seedLevelsFixture(t *testing.T, d *pg.Driver, admitted []string, ties bool) {
	t.Helper()
	ctx := context.Background()
	rng := rand.New(rand.NewSource(20261202))
	if err := d.WriteTransaction(ctx, func(tx graph.Transaction) error {
		var nodes []*graph.Node
		add := func(props *graph.Properties, kinds ...graph.Kind) error {
			n, err := tx.CreateNode(props, kinds...)
			if err == nil {
				nodes = append(nodes, n)
			}
			return err
		}
		named := func(name string) *graph.Properties { return graph.NewProperties().Set("name", name) }
		var specs []func() error
		for i := 0; i < 25; i++ {
			name := fmt.Sprintf("T0-%d", i)
			specs = append(specs, func() error {
				return add(named(name).Set("system_tags", "admin_tier_0"), graph.StringKind("Group"), graph.StringKind("Tag_Tier_Zero"))
			})
		}
		for i := 0; i < 3; i++ {
			name := fmt.Sprintf("PROP-%d", i)
			specs = append(specs, func() error {
				return add(named(name).Set("system_tags", "admin_tier_0 other"), graph.StringKind("Group"))
			})
			kname := fmt.Sprintf("KIND-%d", i)
			specs = append(specs, func() error { return add(named(kname), graph.StringKind("User"), graph.StringKind("Tag_Tier_Zero")) })
		}
		for i := 0; i < 40; i++ {
			name, ud := fmt.Sprintf("C-%d", i), i < 30
			specs = append(specs, func() error {
				return add(named(name).Set("unconstraineddelegation", ud), graph.StringKind("Computer"))
			})
		}
		for i := 0; i < 5; i++ {
			name := fmt.Sprintf("UD-USER-%d", i)
			specs = append(specs, func() error {
				return add(named(name).Set("unconstraineddelegation", true), graph.StringKind("User"))
			})
		}
		for i := 0; i < 260; i++ {
			name, kind := fmt.Sprintf("N-%d", i), "User"
			if i%4 == 0 {
				kind = "Group"
			}
			specs = append(specs, func() error { return add(named(name), graph.StringKind(kind)) })
		}
		rng.Shuffle(len(specs), func(i, j int) { specs[i], specs[j] = specs[j], specs[i] })
		for _, spec := range specs {
			if err := spec(); err != nil {
				return err
			}
		}

		// PostgreSQL keeps one edge per (start, end, kind).
		made := map[string]bool{}
		edge := func(from, to *graph.Node, kind string) error {
			key := fmt.Sprintf("%d/%d/%s", from.ID, to.ID, kind)
			if made[key] {
				return nil
			}
			made[key] = true
			_, err := tx.CreateRelationshipByIDs(from.ID, to.ID, graph.StringKind(kind), graph.NewProperties())
			return err
		}
		kindAt := func() string { return admitted[rng.Intn(len(admitted))] }

		// Each node but the first points at earlier ones: a random tree (or
		// DAG) towards the first node, a few levels deep.
		for i := 1; i < len(nodes); i++ {
			out := 1
			if ties {
				out = 2 + rng.Intn(2)
			}
			for j := 0; j < out; j++ {
				to := nodes[rng.Intn(i)]
				kind := kindAt()
				if err := edge(nodes[i], to, kind); err != nil {
					return err
				}
				if ties && rng.Intn(6) == 0 {
					if err := edge(nodes[i], to, kindAt()); err != nil {
						return err
					}
				}
			}
			if rng.Intn(15) == 0 {
				if err := edge(nodes[i], nodes[i], kindAt()); err != nil {
					return err
				}
			}
			if rng.Intn(4) == 0 {
				if err := edge(nodes[i], nodes[rng.Intn(len(nodes))], "LvlUnadmitted"); err != nil {
					return err
				}
			}
		}
		// The first node closes a two-cycle with its first successor (each
		// still has one admitted outgoing edge).
		if err := edge(nodes[0], nodes[1], kindAt()); err != nil {
			return err
		}

		// A 22-hop chain into a tier-zero group of its own.
		end, err := tx.CreateNode(named("T0-CHAIN").Set("system_tags", "admin_tier_0"), graph.StringKind("Group"), graph.StringKind("Tag_Tier_Zero"))
		if err != nil {
			return err
		}
		next := end
		for i := 0; i < 22; i++ {
			n, err := tx.CreateNode(named(fmt.Sprintf("CHAIN-%d", i)), graph.StringKind("User"))
			if err != nil {
				return err
			}
			if err := edge(n, next, kindAt()); err != nil {
				return err
			}
			next = n
		}
		return nil
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}
}

// TestShortestPathLevelsMatchPostgreSQL compares strategy D (traverse's
// strategyLevels, forced here by a strategy budget ceiling of one: the
// production budgets reach it only on graphs of about a million nodes) with
// PostgreSQL, on the three shipped pre-built texts verbatim, under a range of
// LIMITs and a depth bound, on a graph whose shortest paths are unique and
// one full of ties. Every query must be served.
//
//   - Without a LIMIT (or with one at least the answer's size), the answer is
//     PostgreSQL's: the same pairs, and on the unique graph the same paths.
//   - Under a LIMIT that cuts it, exactly as many rows as PostgreSQL returns,
//     each a pair of PostgreSQL's unlimited answer at that pair's shortest
//     length, its edges real and of admitted kinds.
//   - Under dawgs v0.x, which pushes the LIMIT into its level-by-level
//     harness, PostgreSQL's limited answer holds every pair shorter than the
//     depth the cut falls in (asserted, to pin that premise), and so must the
//     engine's, with the same count at every depth.
//   - Every pair gets the path strategy B gives it, when B answers the same
//     query with the ceiling lifted.
//
// Under dawgs v1.0 it also shows the case the strategy exists for: stock
// PostgreSQL refuses the unlimited Tier Zero query on a low traversal budget
// (SQLSTATE 54000), which the engine answers from memory.
func TestShortestPathLevelsMatchPostgreSQL(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	prebuilts := levelsPrebuilts(t)
	admitted := strings.Split(levelsKindList.FindStringSubmatch(prebuilts[0].text)[1], "|")
	d := graphtest.TestDialect()

	for _, ties := range []bool{false, true} {
		t.Run(fmt.Sprintf("ties=%v", ties), func(t *testing.T) {
			pgDriver, pool := graphtest.OpenPG(t, dsn)
			graphtest.WipeGraph(t, pgDriver)
			var edgeKinds graph.Kinds
			for _, k := range append(append([]string{}, admitted...), "LvlUnadmitted") {
				edgeKinds = append(edgeKinds, graph.StringKind(k))
			}
			schema := graph.Schema{
				Graphs: []graph.Graph{{
					Name:  graphtest.GraphName,
					Nodes: graph.Kinds{graph.StringKind("User"), graph.StringKind("Group"), graph.StringKind("Computer"), graph.StringKind("Tag_Tier_Zero")},
					Edges: edgeKinds,
				}},
				DefaultGraph: graph.Graph{Name: graphtest.GraphName},
			}
			if err := pgDriver.AssertSchema(ctx, schema); err != nil {
				t.Fatalf("assert schema: %v", err)
			}
			seedLevelsFixture(t, pgDriver, admitted, ties)

			eng := New(pgDriver, pool, Config{Enabled: true, Dialect: d, Log: testEngineLogger()})
			if err := eng.RebuildNow(ctx, "manual"); err != nil {
				t.Fatalf("RebuildNow: %v", err)
			}

			oracle := func(t *testing.T, query string) []levelsPath {
				t.Helper()
				var rows []levelsPath
				if err := pgDriver.ReadTransaction(ctx, func(tx graph.Transaction) error {
					var err error
					rows, err = readLevelsPaths(tx.Query(query, map[string]any{}))
					return err
				}); err != nil {
					t.Fatalf("PostgreSQL %s: %v", query, err)
				}
				return rows
			}
			engine := func(t *testing.T, query string, ceiling int) []levelsPath {
				t.Helper()
				restore := interpret.SetStrategyBudgetCeilingForTest(ceiling)
				defer restore()
				var rows []levelsPath
				if err := pgDriver.ReadTransaction(ctx, func(tx graph.Transaction) error {
					result, served := eng.TryCypher(ctx, tx, query, nil)
					if !served {
						return fmt.Errorf("declined")
					}
					var err error
					rows, err = readLevelsPaths(result)
					return err
				}); err != nil {
					t.Fatalf("engine %s (ceiling %d): %v", query, ceiling, err)
				}
				return rows
			}

			isAdmitted := map[string]bool{}
			for _, k := range admitted {
				isAdmitted[k] = true
			}
			for _, pb := range prebuilts {
				for _, bounded := range []bool{false, true} {
					text := pb.text
					if bounded {
						text = strings.Replace(text, "*1..]", "*1..3]", 1)
					}
					name := pb.name
					if bounded {
						name += " *1..3"
					}
					t.Run(name, func(t *testing.T) {
						full := oracle(t, text)
						want := map[string]levelsPath{}
						var depths []int
						for _, p := range full {
							if _, dup := want[p.pair()]; dup {
								t.Fatalf("PostgreSQL returned pair %s twice", p.pair())
							}
							want[p.pair()] = p
							depths = append(depths, p.hops())
						}
						sort.Ints(depths)
						if len(want) < 50 || depths[0] == depths[len(depths)-1] {
							t.Fatalf("fixture: %d pairs at depths %v, want many at several depths", len(want), depths)
						}

						viaB := map[string]string{}
						for _, p := range engine(t, text, 0) {
							viaB[p.pair()] = p.sig()
						}

						limits := []int{0, 1, 7, len(want) - 1, len(want), len(want) + 1}
						for i := 1; i < len(depths); i++ {
							if depths[i] != depths[i-1] {
								limits = append(limits, i, i+1)
							}
						}
						for _, limit := range limits {
							query := text
							if limit > 0 {
								query = fmt.Sprintf("%s LIMIT %d", text, limit)
							}
							got := engine(t, query, 1)
							pgRows := oracle(t, query)
							if len(got) != len(pgRows) {
								t.Fatalf("LIMIT %d: engine %d rows, PostgreSQL %d", limit, len(got), len(pgRows))
							}
							cut := 0
							if len(got) > 0 {
								cut = depths[len(got)-1]
							}
							seen := map[string]bool{}
							perDepth := map[int]int{}
							for _, p := range got {
								ref, ok := want[p.pair()]
								if !ok {
									t.Fatalf("LIMIT %d: pair %s is not in PostgreSQL's answer", limit, p.pair())
								}
								if seen[p.pair()] {
									t.Fatalf("LIMIT %d: pair %s twice", limit, p.pair())
								}
								seen[p.pair()] = true
								perDepth[p.hops()]++
								if p.hops() != ref.hops() {
									t.Fatalf("LIMIT %d: pair %s has %d hops, its shortest is %d", limit, p.pair(), p.hops(), ref.hops())
								}
								if !ties && p.sig() != ref.sig() {
									t.Fatalf("LIMIT %d: pair %s path %s, PostgreSQL's (the only shortest) %s", limit, p.pair(), p.sig(), ref.sig())
								}
								if p.sig() != viaB[p.pair()] {
									t.Fatalf("LIMIT %d: pair %s path %s, strategy B's %s", limit, p.pair(), p.sig(), viaB[p.pair()])
								}
								for _, k := range p.kinds {
									if !isAdmitted[k] {
										t.Fatalf("LIMIT %d: pair %s walks an edge of kind %s", limit, p.pair(), k)
									}
								}
							}
							for pair, ref := range want {
								if ref.hops() < cut && !seen[pair] {
									t.Fatalf("LIMIT %d: pair %s at depth %d missing below the cut at %d", limit, pair, ref.hops(), cut)
								}
								if ref.hops() > cut && seen[pair] {
									t.Fatalf("LIMIT %d: pair %s at depth %d past the cut at %d", limit, pair, ref.hops(), cut)
								}
							}

							pgPerDepth := map[int]int{}
							pgBelow := 0
							for _, p := range pgRows {
								pgPerDepth[p.hops()]++
								if p.hops() < cut {
									pgBelow++
								}
							}
							below := 0
							for _, n := range depths[:len(got)] {
								if n < cut {
									below++
								}
							}
							if d == dialect.Legacy {
								if pgBelow != below {
									t.Fatalf("LIMIT %d: PostgreSQL returned %d pairs below depth %d, the whole answer has %d: dawgs v0.x no longer pushes the LIMIT into its harness", limit, pgBelow, cut, below)
								}
								for depth, n := range pgPerDepth {
									if perDepth[depth] != n {
										t.Fatalf("LIMIT %d: %d engine rows at depth %d, PostgreSQL %d", limit, perDepth[depth], depth, n)
									}
								}
							} else if pgBelow != below {
								t.Logf("LIMIT %d: PostgreSQL kept %d of the %d pairs below depth %d (dawgs v1.0 keeps arbitrary rows)", limit, pgBelow, below, cut)
							}
						}
					})
				}
			}

			if d != dialect.V1 || ties {
				return
			}
			t.Run("stock postgresql refuses on its budget", func(t *testing.T) {
				cfg, err := pgxpool.ParseConfig(dsn)
				if err != nil {
					t.Fatal(err)
				}
				if cfg.ConnConfig.RuntimeParams == nil {
					cfg.ConnConfig.RuntimeParams = map[string]string{}
				}
				cfg.ConnConfig.RuntimeParams["dawgs.traversal_state_limit"] = "50"
				cfg.ConnConfig.RuntimeParams["dawgs.traversal_byte_limit"] = "9000000000000000000"
				low, err := pg.NewPool(cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer low.Close()
				stock := pg.NewDriver(size.Gibibyte, low)
				if err := stock.AssertSchema(ctx, schema); err != nil {
					t.Fatal(err)
				}
				text := prebuilts[0].text
				err = stock.ReadTransaction(ctx, func(tx graph.Transaction) error {
					_, err := readLevelsPaths(tx.Query(text, map[string]any{}))
					return err
				})
				var pgErr *pgconn.PgError
				if !errors.As(err, &pgErr) || pgErr.Code != "54000" {
					t.Fatalf("stock PostgreSQL on a traversal budget of 50: %v, want SQLSTATE 54000", err)
				}
				if got := engine(t, text, 1); len(got) != len(oracle(t, text)) {
					t.Fatalf("engine served %d rows, PostgreSQL with the budget lifted %d", len(got), len(oracle(t, text)))
				}
			})
		})
	}
}
