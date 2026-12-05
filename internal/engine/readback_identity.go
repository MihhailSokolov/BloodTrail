// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sort"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// identityPropertyPattern is the set of names IsIdentityProperty accepts.
var identityPropertyPattern = regexp.MustCompile(`^[a-z0-9_]{1,64}$`)

// IsIdentityProperty reports whether name can key a NodeIdentity: a plain
// lowercase identifier of at most 64 bytes, the characters BloodHound's
// property names use. Read-back writes the name into its SQL as a literal --
// an expression index such as objectid's unique one is matched only by a
// literal key -- so nothing else is accepted (write_observer.go records a
// fallback instead).
func IsIdentityProperty(name string) bool {
	return identityPropertyPattern.MatchString(name)
}

// sqlStateNoArbiter is PostgreSQL's invalid_column_reference, which INSERT
// ... ON CONFLICT raises while it is planned when no unique index matches its
// conflict target ("there is no unique or exclusion constraint matching the
// ON CONFLICT specification").
const sqlStateNoArbiter = "42P10"

// identityArbiter asks PostgreSQL whether dawgs' upsert of a node identified
// by property could run on partition at all. dawgs upserts such a node with
// INSERT ... ON CONFLICT ((properties->>'<property>')) DO UPDATE into the
// graph's node partition (query.FormatNodeUpsert, the same in every supported
// version), and PostgreSQL plans that statement only when a unique index
// matches the conflict target; otherwise it refuses it with 42P10 before
// touching a row. So EXPLAIN of the same conflict target -- planned, never
// executed -- answers with PostgreSQL's own arbiter inference: true means the
// upsert could have created or merged a node through this property, and the
// node lookup below is an index scan on that very index; false means no node
// was touched through it, and there is nothing to look up.
//
// That is what keeps a property no index covers from costing a scan of the
// whole node partition on every apply: BloodHound identifies the members it
// could not resolve by distinguishedname, which no index covers, and looking
// that up directly read about 1.3 GB per apply on a million-node graph.
//
// Any other error is returned, and fails the read-back closed.
//
// Planning the INSERT takes a RowExclusiveLock on the node partition, as the
// upsert itself would. So an apply carrying identity keys waits behind a
// non-concurrent CREATE INDEX on that partition (ShareLock) until the
// read-back bound expires (applyReadBackTimeout), and then falls back. Only
// schema DDL takes such a lock; ordinary reads and writes do not conflict.
func identityArbiter(ctx context.Context, db planSafeDB, partition, property string) (bool, error) {
	if !IsIdentityProperty(property) {
		return false, fmt.Errorf("engine: readBack: %q cannot name an identity property", property)
	}
	statement := "EXPLAIN (COSTS OFF) INSERT INTO " + pgx.Identifier{partition}.Sanitize() +
		" (graph_id, kind_ids, properties) VALUES (0, '{}', '{}') " + identityConflictTarget(property) + " DO NOTHING"

	var planLine string
	err := db.QueryRow(ctx, statement).Scan(&planLine)
	var pgErr *pgconn.PgError
	switch {
	case err == nil:
		return true, nil
	case errors.As(err, &pgErr) && pgErr.Code == sqlStateNoArbiter:
		return false, nil
	default:
		return false, fmt.Errorf("engine: readBack: probe the %s upsert's arbiter index: %w", property, err)
	}
}

// identityConflictTarget is the ON CONFLICT target dawgs' upsert of a node
// identified by property carries (query.FormatNodeUpsert's
// formatConflictMatcher), which identityArbiter probes; a unit test pins it
// against the linked dawgs.
func identityConflictTarget(property string) string {
	return "ON CONFLICT ((properties->>'" + property + "'))"
}

// identityComparisonTexts asks PostgreSQL for the text `properties->>'k'`
// yields for each identity's value -- the comparison dawgs' ON CONFLICT makes
// -- by reading each JSON encoding back through jsonb. The engine never
// reproduces jsonb's text output itself: a struct value, such as the one
// BloodHound identifies an unresolved member by, comes back as jsonb's own
// canonical rendering of the object, which no Go encoder promises to match.
// The result is aligned with identities. A value whose text is NULL (JSON
// null, which write_observer.go never records) is an error.
func identityComparisonTexts(ctx context.Context, db planSafeDB, identities []NodeIdentity) ([]string, error) {
	texts := make([]string, 0, len(identities))
	for lo := 0; lo < len(identities); lo += readbackObjectIDChunk {
		hi := min(lo+readbackObjectIDChunk, len(identities))
		encoded := make([]string, 0, hi-lo)
		for _, identity := range identities[lo:hi] {
			encoded = append(encoded, identity.JSON)
		}

		rows, err := db.Query(ctx, "SELECT u.v::jsonb #>> '{}' FROM unnest($1::text[]) WITH ORDINALITY AS u(v, ord) ORDER BY u.ord", encoded)
		if err != nil {
			return nil, fmt.Errorf("engine: readBack: read identity comparison texts: %w", err)
		}
		for rows.Next() {
			var text *string
			if err := rows.Scan(&text); err != nil {
				rows.Close()
				return nil, fmt.Errorf("engine: readBack: scan an identity comparison text: %w", err)
			}
			if text == nil {
				rows.Close()
				return nil, fmt.Errorf("engine: readBack: an identity value has no text")
			}
			texts = append(texts, *text)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("engine: readBack: identity comparison text rows: %w", err)
		}
	}
	if len(texts) != len(identities) {
		return nil, fmt.Errorf("engine: readBack: %d identity comparison texts for %d identities", len(texts), len(identities))
	}
	return texts, nil
}

// readBackNodesByIdentity resolves identities (ChangeSet.NodeIdentities) to
// the nodes PostgreSQL holds under them, like readBackNodesByObjectID does
// for objectids: every matching row, and which node ids each identity names.
// For each property it first asks whether dawgs' upsert could have touched a
// node through it at all (identityArbiter); a property no unique index covers
// names no node the write touched, and is not looked up. For one that is
// covered, the lookup compares the PostgreSQL-computed text
// (identityComparisonTexts) on the graph's own partition, an index scan:
//
//	SELECT id, kind_ids, properties, properties->>'<k>' FROM node
//	 WHERE graph_id = $1 AND properties->>'<k>' = ANY($2::text[])
//
// The unique index lets each text match at most one row, so a batch that
// returns more rows than texts is an error rather than a set to stage.
func readBackNodesByIdentity(ctx context.Context, db planSafeDB, graphID int32, partition string, identities []NodeIdentity) ([]nodeState, map[NodeIdentity][]uint64, error) {
	if len(identities) == 0 {
		return nil, nil, nil
	}
	texts, err := identityComparisonTexts(ctx, db, identities)
	if err != nil {
		return nil, nil, err
	}

	byProperty := make(map[string]map[string][]NodeIdentity)
	for i, identity := range identities {
		named := byProperty[identity.Property]
		if named == nil {
			named = make(map[string][]NodeIdentity)
			byProperty[identity.Property] = named
		}
		named[texts[i]] = append(named[texts[i]], identity)
	}
	properties := make([]string, 0, len(byProperty))
	for property := range byProperty {
		properties = append(properties, property)
	}
	sort.Strings(properties)

	var rows []nodeState
	identToIDs := make(map[NodeIdentity][]uint64)
	for _, property := range properties {
		covered, err := identityArbiter(ctx, db, partition, property)
		if err != nil {
			return nil, nil, err
		}
		if !covered {
			continue
		}

		named := byProperty[property]
		values := make([]string, 0, len(named))
		for text := range named {
			values = append(values, text)
		}
		sort.Strings(values)

		for lo := 0; lo < len(values); lo += readbackObjectIDChunk {
			hi := min(lo+readbackObjectIDChunk, len(values))
			if err := nodesByIdentityLookup(ctx, db, graphID, property, values[lo:hi], named, &rows, identToIDs); err != nil {
				return nil, nil, err
			}
		}
	}
	return rows, identToIDs, nil
}

// nodesByIdentityLookup is the lookup readBackNodesByIdentity runs per batch:
// readBackNodesByIdentityBatch, held in a variable only so a test can see
// which properties were looked up at all.
var nodesByIdentityLookup = readBackNodesByIdentityBatch

// readBackNodesByIdentityBatch runs readBackNodesByIdentity's lookup over one
// batch of comparison texts of one property.
func readBackNodesByIdentityBatch(ctx context.Context, db planSafeDB, graphID int32, property string, batch []string,
	named map[string][]NodeIdentity, rows *[]nodeState, identToIDs map[NodeIdentity][]uint64) error {
	key := "properties->>'" + property + "'"
	r, err := db.Query(ctx, "SELECT id, kind_ids, properties, "+key+" FROM node WHERE graph_id = $1 AND "+key+" = ANY($2::text[])", graphID, batch)
	if err != nil {
		return fmt.Errorf("engine: readBack: query nodes by %s: %w", property, err)
	}
	defer r.Close()

	found := 0
	for r.Next() {
		var (
			id        int64
			kindIDs   []int16
			propsJSON []byte
			text      string
		)
		if err := r.Scan(&id, &kindIDs, &propsJSON, &text); err != nil {
			return fmt.Errorf("engine: readBack: scan node by %s: %w", property, err)
		}
		if found++; found > len(batch) {
			return fmt.Errorf("engine: readBack: more nodes by %s than its unique index allows", property)
		}
		ns := nodeState{id: uint64(id), kindIDs: kindIDs, propsJSON: propsJSON}
		*rows = append(*rows, ns)
		for _, identity := range named[text] {
			identToIDs[identity] = append(identToIDs[identity], ns.id)
		}
	}
	if err := r.Err(); err != nil {
		return fmt.Errorf("engine: readBack: node-by-%s rows: %w", property, err)
	}
	return nil
}

// identityTripleKeys sorts the identity-keyed triples (ChangeSet.
// EdgeTriplesByIdentity) by what readBackNodesByIdentity resolved their
// endpoints to, exactly as rekeyedTripleKeys sorts the objectid-keyed ones it
// is handed: both endpoints resolved -- every (start, end) combination joins
// pending, queried in the first triple pass (or, for a kind PostgreSQL never
// asserted, absentTriples under unresolvedTripleKind); one resolved -- an
// endpoint-keyed fan-out on it (readBackEdgesByEndpoint); neither, or one
// with an unresolved kind -- counted in unnameable, which readBack turns into
// a fallback for a write that completed cleanly and skips for one that did
// not.
//
// Unlike the objectid path, identity keys do not consult the View: the nodes
// it knows under an identity that PostgreSQL no longer names are neither
// re-read by id nor used to name an endpoint (collectViewCandidates,
// rekeyedTripleKeys). An endpoint PostgreSQL does not name is found through
// the other endpoint's fan-out, or not at all, and a triple with neither
// endpoint named falls back after a clean commit and is skipped after a
// failed one -- the objectid path's re-keyed-endpoint residual, without the
// View's help. That residual needs an identity upsert that committed a row
// whose identity another writer then changed, which no BloodHound write does
// today: its one identity-keyed write, the group member it could not resolve,
// mixes identity properties within one flush, which stock dawgs refuses
// before any SQL, so that batch fails and creates nothing through it.
func identityTripleKeys(identToIDs map[NodeIdentity][]uint64, resolvedTripleKinds map[string]int16, triples []EdgeTripleIdentityRef,
	pending map[edgeKey]struct{}, absentTriples map[tripleKey]struct{}) (fanouts []endpointFanout, unnameable int) {
	grouped := make(map[fanoutGroup]map[uint64]struct{})
	for _, t := range triples {
		startIDs, endIDs := identToIDs[t.Start], identToIDs[t.End]
		kindID, kindOK := resolvedTripleKinds[kindName(t.Kind)]

		switch {
		case len(startIDs) > 0 && len(endIDs) > 0:
			for _, start := range startIDs {
				for _, end := range endIDs {
					if !kindOK {
						absentTriples[tripleKey{start: start, end: end, kindID: unresolvedTripleKind}] = struct{}{}
						continue
					}
					pending[edgeKey{start: start, end: end, kind: kindID}] = struct{}{}
				}
			}
		case !kindOK:
			unnameable++
		case len(startIDs) > 0:
			addToFanoutGroup(grouped, edgeStartSide, kindID, startIDs)
		case len(endIDs) > 0:
			addToFanoutGroup(grouped, edgeEndSide, kindID, endIDs)
		default:
			unnameable++
		}
	}
	return sortedFanouts(grouped), unnameable
}

// addToFanoutGroup adds ids to the (side, kind) fan-out group in grouped.
func addToFanoutGroup(grouped map[fanoutGroup]map[uint64]struct{}, side edgeEndpointSide, kindID int16, ids []uint64) {
	group := fanoutGroup{side: side, kindID: kindID}
	members, ok := grouped[group]
	if !ok {
		members = make(map[uint64]struct{}, len(ids))
		grouped[group] = members
	}
	for _, id := range ids {
		members[id] = struct{}{}
	}
}

// mergeFanouts combines two fan-out lists into one, merging the groups they
// share, so a (side, kind) pair is still queried once.
func mergeFanouts(a, b []endpointFanout) []endpointFanout {
	if len(b) == 0 {
		return a
	}
	if len(a) == 0 {
		return b
	}
	grouped := make(map[fanoutGroup]map[uint64]struct{})
	for _, f := range append(append([]endpointFanout(nil), a...), b...) {
		addToFanoutGroup(grouped, f.side, f.kindID, f.ids)
	}
	return sortedFanouts(grouped)
}
