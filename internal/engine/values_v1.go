// SPDX-License-Identifier: Apache-2.0

// values_v1.go holds the output-boundary value rules of dialect.V1: how
// dawgs v1.0's PostgreSQL driver hands a query's values back, which the
// served result must reproduce down to the Go type.
//
// dawgs v1.0 installs its own JSON codec on every pooled connection
// (drivers/pg/json_codec.go). It decodes a jsonb value with UseNumber and
// types each number by its token (internal/jsonutil/numbers.go): an integer
// token, with no '.', 'e' or 'E', is an int64, and any other token a
// float64. An integer token beyond int64 is an error, which fails the whole
// query. It also dropped v0.x's second decode of a jsonb string whose text
// looks like JSON (drivers/pg/result.go), so such a string comes back as the
// string.
//
// The replica and the interpreter keep every number as a float64 under both
// dialects; only the materialisation in serve_cypher.go applies these rules,
// once, as a value leaves the engine. Two sources of numbers reach it:
//
//   - A list or object stored in a node's bag still has the JSON text
//     PostgreSQL rendered, so decodeJSONV1 decodes that text by token, exactly
//     as dawgs does: `[5.0]` is []any{float64(5)}, `[9007199254740993]` the
//     exact int64.
//   - Every other number is a float64: a scalar property, or a list or
//     object the interpreter has already decoded. normalizeNumbersV1 types it
//     from its canonical spelling instead: int64 when integral and inside
//     int64, float64 otherwise. That is the token rule wherever the stored
//     spelling is canonical (snapshot's numberSpellingCanonical): the
//     canonical spelling of an integral float64 never has a '.' or an
//     exponent, so it is an integer token, and the int64 is that token's
//     value -- the float64's own below 2^53, and past it whatever the
//     shortest spelling says (normalizeNumberV1). A spelling that is not
//     canonical never gets here. The planner declines any query
//     reading a property that holds one (View.NumbersCanonical, interpret's
//     checkPropertyLookup), and a node holding one as a scalar refuses to
//     materialise (View.PropNodeMapExact, errNumberSpelling).
//
// Where dawgs fails on an integer beyond int64, the engine returns a float64,
// what dawgs v0.x returned (spec 6.3): an answer instead of an error.

package engine

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"math"
	"strconv"
	"strings"

	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// twoTo63 is 2^63, the first float64 past int64's range; -twoTo63 is
// math.MinInt64 exactly. Below twoTo53 every integer is a float64, so an
// integral float64 there spells exactly its own value.
const (
	twoTo63 = float64(1 << 63)
	twoTo53 = float64(1 << 53)
)

// normalizeNumberV1 is normalizeNumbersV1 for one float64: an int64 when the
// value is integral and inside int64's range, the float64 otherwise. -0
// becomes int64(0), as the token "-0" would.
//
// The int64 is the one dawgs reads from the number's canonical spelling,
// which is the stored one (see this file's doc). Below 2^53 that is the
// float64's own value. Past it the shortest spelling can stop short of the
// value: the float64 2^63-1024 is spelled 9223372036854775000, which dawgs
// v1.0 returns as int64(9223372036854775000), not 9223372036854774784. So
// there the spelling is parsed, as dawgs parses the token.
func normalizeNumberV1(f float64) any {
	if f < -twoTo63 || f >= twoTo63 || f != math.Trunc(f) {
		return f
	}
	if f > -twoTo53 && f < twoTo53 {
		return int64(f)
	}
	if i, err := strconv.ParseInt(strconv.FormatFloat(f, 'f', -1, 64), 10, 64); err == nil {
		return i
	}
	return f
}

// normalizeNumbersV1 applies normalizeNumberV1 to every float64 in v,
// recursively through []any and map[string]any (see this file's doc for why
// that equals dawgs' token rule here). Lists and maps are copied,
// never changed in place: the interpreter may hand the same value to more
// than one row.
func normalizeNumbersV1(v any) any {
	switch x := v.(type) {
	case float64:
		return normalizeNumberV1(x)
	case []any:
		out := make([]any, len(x))
		for i, el := range x {
			out[i] = normalizeNumbersV1(el)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, el := range x {
			out[k] = normalizeNumbersV1(el)
		}
		return out
	default:
		return v
	}
}

// decodeJSONV1 decodes raw, a list or object's stored JSON text, as dawgs
// v1.0's codec does (unmarshalJSONNumbers, drivers/pg/json_codec.go).
//
// It runs once for every list and object of every node an answer returns,
// and almost every such value holds no number: the empty lists every
// BloodHound user carries (serviceprincipalnames, sidhistory) and lists of
// text. Typing numbers by token cannot change a value with no number in it,
// so that text skips the token decoder: an empty list is emptyJSONListV1, an
// empty object a new map, and anything else one plain json.Unmarshal, which
// also fails on invalid or trailing text. A caller may change the value it
// gets, so each call returns one of its own, apart from the empty list, which
// has nothing to change.
func decodeJSONV1(raw []byte) (any, error) {
	switch string(raw) {
	case "[]":
		return emptyJSONListV1, nil
	case "{}":
		return map[string]any{}, nil
	}
	if !jsonHasNumber(raw) {
		var v any
		if err := json.Unmarshal(raw, &v); err != nil {
			return nil, err
		}
		return v, nil
	}
	return decodeJSONV1Tokens(raw)
}

// emptyJSONListV1 is the empty list decodeJSONV1 returns, boxed once: boxing
// a slice allocates. It can be shared, since a slice of capacity 0 has no
// element to set and every append to it allocates a new array.
var emptyJSONListV1 any = []any{}

// jsonHasNumber reports whether raw could hold a number token: whether a
// '-' or a digit appears outside every string. Text that is not valid JSON
// may answer either way; json.Unmarshal and the token decoder both reject it.
func jsonHasNumber(raw []byte) bool {
	inString := false
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if inString {
			switch c {
			case '\\':
				i++
			case '"':
				inString = false
			}
			continue
		}
		switch {
		case c == '"':
			inString = true
		case c == '-' || ('0' <= c && c <= '9'):
			return true
		}
	}
	return false
}

// decodeJSONV1Tokens is decodeJSONV1 by dawgs' own steps: UseNumber, one
// value with nothing after it, then each number typed by its token
// (jsonNumberV1).
func decodeJSONV1Tokens(raw []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		if err == nil {
			err = errTrailingJSON
		}
		return nil, err
	}
	return typeJSONNumbersV1(v)
}

// errTrailingJSON is decodeJSONV1's error for text holding more than one
// JSON value, which dawgs' codec rejects too.
var errTrailingJSON = errors.New("engine: unexpected trailing JSON value")

// typeJSONNumbersV1 replaces every json.Number in a value decoded with
// UseNumber by jsonNumberV1's typed number, in place: the value is decodeJSONV1's
// own, fresh from the decoder.
func typeJSONNumbersV1(v any) (any, error) {
	switch x := v.(type) {
	case json.Number:
		return jsonNumberV1(x)
	case []any:
		for i, el := range x {
			typed, err := typeJSONNumbersV1(el)
			if err != nil {
				return nil, err
			}
			x[i] = typed
		}
	case map[string]any:
		for k, el := range x {
			typed, err := typeJSONNumbersV1(el)
			if err != nil {
				return nil, err
			}
			x[k] = typed
		}
	}
	return v, nil
}

// jsonNumberV1 types one JSON number token as dawgs v1.0's jsonutil.
// NormalizeNumbers does: an integer token is an int64, any other a float64.
// An integer token beyond int64 is where dawgs fails the query; it is a
// float64 here (spec 6.3). A token beyond float64 fails here as in dawgs.
func jsonNumberV1(n json.Number) (any, error) {
	if !strings.ContainsAny(string(n), ".eE") {
		if i, err := n.Int64(); err == nil {
			return i, nil
		}
	}
	return n.Float64()
}

// nodePropertiesV1 is node n's property bag as dawgs v1.0 decodes the node's
// jsonb: lists and objects decoded from their stored text by token,
// scalar numbers typed by value. ok is false when the bag holds a number
// whose stored spelling is not canonical, which the replica cannot give
// back (View.PropNodeMapExact).
func nodePropertiesV1(snap *snapshot.View, n snapshot.NodeID) (map[string]any, bool) {
	return snap.PropNodeMapExact(n, decodeJSONV1, normalizeNumberV1)
}

// materializeScalarV1 is materializeScalar under dialect.V1's rules. No
// column is decoded a second time (dawgs v1.0 dropped that). A valueDefault
// column is a jsonb one, so its numbers are typed as dawgs' codec types
// them (normalizeNumbersV1); a valueFloat8 column is float8, so its value
// stays a float64 even when integral; a valueText column is text. The
// integer calls convert as under Legacy.
func materializeScalarV1(v any, vk valueKind) any {
	switch vk {
	case valueInt64:
		if f, ok := v.(float64); ok {
			return int64(f)
		}
	case valueInt32:
		if f, ok := v.(float64); ok {
			return int32(f)
		}
	case valueText, valueFloat8:
	default:
		return normalizeNumbersV1(v)
	}
	return v
}

// mapJSONNodeCompositeV1 is the V1 mapper's MapFunc for a *graph.Node target
// presented with a decoded JSON object. dawgs v1.0's pg mapper hands such an
// object to nodeComposite.FromMap (drivers/pg/types.go), which accepts it
// when jsonNodeCompositeV1 does; ToNode then fills the node's id, kinds and
// properties. ops.FetchByQuery tries this target before *graph.Path, so
// such an object becomes a node of the current path.
func mapJSONNodeCompositeV1(rawValue, target any) bool {
	object, isObject := rawValue.(map[string]any)
	if !isObject {
		return false
	}
	nodeTarget, isNodeTarget := target.(*graph.Node)
	if !isNodeTarget {
		return false
	}
	node, ok := jsonNodeCompositeV1(object)
	if !ok {
		return false
	}
	nodeTarget.ID, nodeTarget.Kinds, nodeTarget.Properties = node.ID, node.Kinds, node.Properties
	return true
}

// mapJSONPathCompositeV1 is mapCypherJSONObjectValue under dialect.V1, after
// dawgs v1.0's pathComposite.FromMap and ToPath: an object maps into a
// *graph.Path when its "nodes" key, if present, is a list of node composites
// (jsonNodeCompositeV1) and its "edges" key, if present, a list of edge
// composites. An edge composite's kind_id must be an int8 or int16, which no
// decoded JSON number is, so only an empty "edges" list passes. The path
// holds the listed nodes, in order, and no edges.
func mapJSONPathCompositeV1(rawValue, target any) bool {
	object, isObject := rawValue.(map[string]any)
	if !isObject {
		return false
	}
	pathTarget, isPathTarget := target.(*graph.Path)
	if !isPathTarget {
		return false
	}

	var nodes []*graph.Node
	if raw, present := object["nodes"]; present {
		list, isList := raw.([]any)
		if !isList {
			return false
		}
		for _, el := range list {
			composite, isObject := el.(map[string]any)
			if !isObject {
				return false
			}
			node, ok := jsonNodeCompositeV1(composite)
			if !ok {
				return false
			}
			nodes = append(nodes, node)
		}
	}
	if raw, present := object["edges"]; present {
		if list, isList := raw.([]any); !isList || len(list) > 0 {
			return false
		}
	}

	pathTarget.Nodes = make([]*graph.Node, len(nodes))
	copy(pathTarget.Nodes, nodes)
	pathTarget.Edges = make([]*graph.Relationship, 0)
	return true
}

// jsonNodeCompositeV1 reports whether dawgs v1.0's nodeComposite.FromMap
// accepts object, and returns the node ToNode builds from it. FromMap needs
// an "id" its castAndAssignMapValue widens to an int64 (any signed integer
// type; a decoded JSON integer is an int64), a "kind_ids" list of int16s and
// a "properties" object. No decoded JSON number is an int16, so only an
// empty kind_ids list passes, which ToNode maps to an empty, non-nil
// graph.Kinds without asking the kind table -- as dawgs' kind mappers do for
// an empty list.
func jsonNodeCompositeV1(object map[string]any) (*graph.Node, bool) {
	var id int64
	switch x := object["id"].(type) {
	case int8:
		id = int64(x)
	case int16:
		id = int64(x)
	case int32:
		id = int64(x)
	case int64:
		id = x
	case int:
		id = int64(x)
	default:
		return nil, false
	}
	if kindIDs, isList := object["kind_ids"].([]any); !isList || len(kindIDs) > 0 {
		return nil, false
	}
	props, isObject := object["properties"].(map[string]any)
	if !isObject {
		return nil, false
	}
	return &graph.Node{ID: graph.ID(id), Kinds: graph.Kinds{}, Properties: graph.AsProperties(props)}, true
}
