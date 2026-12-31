// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"bytes"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// A write can create a row under an identity the View still holds under
// another id: an objectid, or a relationship's endpoints and kind, both of
// which BloodHound's schema keeps unique. Another write has then removed the
// old row, or re-keyed it, and has not been applied yet; a batch is applied
// only when it ends, long after its flushes have committed. Publishing the new
// row beside the old one would serve a pair PostgreSQL never held. So readBack
// asks PostgreSQL about the old row too, whichever way the new one was found.
//
// The old row is read back rather than taken for gone: a node may only have
// been re-keyed, and a graph asserted without the objectid constraint can hold
// two nodes under one.

// rereadReplacedNodes adds to found, the node rows read back so far, and to
// absent what PostgreSQL holds now of every node view knows under one of
// their objectids. skip holds the rows whose objectid has been asked about
// already. A node re-read this way can itself have been re-keyed to an
// objectid view holds another node under, so each round looks at the rows the
// one before it found, until there are none. over reports that the nodes can
// stage more than candidateStagingBound allows, and that found is incomplete.
func rereadReplacedNodes(view *snapshot.View, found map[uint64]nodeState, absent []uint64, skip []nodeState,
	read func([]uint64) (map[uint64]nodeState, error)) (stillAbsent []uint64, over bool, err error) {
	asked := make(map[uint64]struct{}, len(found))
	for _, ns := range skip {
		asked[ns.id] = struct{}{}
	}
	for {
		var objectIDs []string
		for id, ns := range found {
			if _, ok := asked[id]; ok {
				continue
			}
			asked[id] = struct{}{}
			if objectID, ok := findObjectID(ns.propsJSON); ok {
				objectIDs = append(objectIDs, objectID)
			}
		}
		objectIDs = unansweredObjectIDs(view, objectIDs, found)
		if len(objectIDs) == 0 {
			return absent, false, nil
		}
		candidates, err := collectViewCandidates(view, nil, &ChangeSet{}, objectIDs, candidateStagingBound(view))
		if err != nil {
			return nil, false, err
		}
		if candidates.over {
			return nil, true, nil
		}
		absent, err = rereadByID(candidates.nodeIDs(), found, absent, read)
		if err != nil {
			return nil, false, err
		}
	}
}

// findObjectID is objectIDFromProps for a caller that may be told of an
// objectid the node does not have, one inside a nested object, but never miss
// the one it has. That lets it search the text PostgreSQL writes a jsonb
// object as, instead of decoding every property of every node a batch updated
// by id. A quote inside a string is escaped there, so what it searches for is
// always a member.
func findObjectID(propsJSON []byte) (string, bool) {
	member := []byte(`"objectid": "`)
	if _, value, ok := bytes.Cut(propsJSON, member); ok && !bytes.Contains(value, member) {
		if value, _, ok = bytes.Cut(value, []byte{'"'}); ok && !bytes.ContainsRune(value, '\\') {
			return string(value), true
		}
	}
	return objectIDFromProps(propsJSON)
}

// replacedEdgeIDs returns the ids of the edges view holds under the endpoints
// and kind of one of found, the edge rows read back so far, that are not among
// them.
func replacedEdgeIDs(view *snapshot.View, found map[uint64]edgeState) []uint64 {
	var ids []uint64
	for _, es := range found {
		for _, id := range view.EdgeIDsOfTriple(es.start, es.end, es.kindID) {
			if _, answered := found[id]; !answered {
				ids = append(ids, id)
			}
		}
	}
	return ids
}
