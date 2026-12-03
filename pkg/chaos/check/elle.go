package check

import (
	"fmt"
	"sort"
	"strings"
)

// AnomalyType names an anomaly class. Cycle anomalies that need realtime or
// process-order edges carry a "-realtime" or "-process" suffix.
type AnomalyType string

const (
	G0             AnomalyType = "G0"                 // write cycle (ww edges only)
	G1a            AnomalyType = "G1a"                // aborted read
	G1b            AnomalyType = "G1b"                // intermediate read
	G1c            AnomalyType = "G1c"                // circular information flow (ww + wr)
	GSingle        AnomalyType = "G-single"           // cycle with exactly one rw edge (read skew)
	GNonadjacent   AnomalyType = "G-nonadjacent"      // cycle with >=2 rw edges, no two adjacent
	G2Item         AnomalyType = "G2-item"            // cycle with >=2 rw edges, two adjacent (write skew)
	LostUpdate     AnomalyType = "lost-update"        // two txns read the same version and both append
	DuplicateElems AnomalyType = "duplicate-elements" // a read contains an element twice
	Internal       AnomalyType = "internal"           // a txn's reads disagree with its own earlier ops
	GarbageRead    AnomalyType = "garbage-read"       // a read contains a value nobody appended
	Incompatible   AnomalyType = "incompatible-order" // two reads of a key are not prefix-related
	InvalidHistory AnomalyType = "invalid-history"    // the history itself is malformed
)

const (
	realtimeSuffix = "-realtime"
	processSuffix  = "-process"
)

// Base strips the "-realtime" / "-process" suffix.
func (t AnomalyType) Base() AnomalyType {
	s := string(t)
	s = strings.TrimSuffix(s, realtimeSuffix)
	s = strings.TrimSuffix(s, processSuffix)
	return AnomalyType(s)
}

// Level is the isolation level a history is checked against.
type Level int

const (
	// SnapshotIsolation forbids everything except G2-item. With
	// Opts.Realtime this is strong (realtime) snapshot isolation.
	SnapshotIsolation Level = iota
	// Serializable forbids every anomaly. With Opts.Realtime this is strict
	// serializability.
	Serializable
)

func (l Level) String() string {
	if l == Serializable {
		return "serializable"
	}
	return "snapshot-isolation"
}

// Forbids reports whether anomaly type t violates level l.
//
// Under snapshot isolation every dependency cycle contains two adjacent rw
// edges (Fekete et al.), also when realtime/process edges are included,
// so only G2-item (which has such a pair) is permitted.
func (l Level) Forbids(t AnomalyType) bool {
	if l == Serializable {
		return true
	}
	return t.Base() != G2Item
}

// CycleStep is one edge of a dependency cycle.
type CycleStep struct {
	From int    `json:"from"` // history index
	To   int    `json:"to"`
	Kind string `json:"kind"` // "ww", "wr", "rw", "realtime", "process"
	Why  string `json:"why"`
}

// Anomaly is one detected anomaly.
type Anomaly struct {
	Type AnomalyType `json:"type"`
	// Txns are the history indices of the transactions involved. For cycle
	// anomalies they are in cycle order.
	Txns []int  `json:"txns"`
	Key  string `json:"key,omitempty"`
	// Cycle is set for cycle anomalies; Cycle[i].To == Cycle[i+1].From.
	Cycle       []CycleStep `json:"cycle,omitempty"`
	Explanation string      `json:"explanation"`
	// Forbidden reports whether this anomaly violates the checked level.
	Forbidden bool `json:"forbidden"`
}

// Opts configures the list-append checker.
type Opts struct {
	// Realtime adds an edge T1 -> T2 whenever T1 completed before T2 was
	// invoked (strict serializability / strong SI).
	Realtime bool
	// Process adds an edge between consecutive transactions of the same
	// process (session order).
	Process bool
	// MaxPerType caps how many anomalies of each type are kept in
	// Result.Anomalies (Result.Counts is unaffected). 0 means 8.
	MaxPerType int
}

// Result is the outcome of a list-append check.
type Result struct {
	// Valid is true when no anomaly forbidden at Level was found.
	Valid bool   `json:"valid"`
	Level string `json:"level"`
	// Anomalies lists everything found, including anomalies the level
	// permits (Forbidden == false).
	Anomalies []Anomaly `json:"anomalies"`
	// Counts is the number of anomalies found per type (before MaxPerType
	// truncation; cycle anomalies are reported once per component, not
	// exhaustively).
	Counts map[AnomalyType]int `json:"counts"`

	Txns     int `json:"txns"`      // operations in the history
	OKTxns   int `json:"ok_txns"`   // committed
	InfoTxns int `json:"info_txns"` // indeterminate
	Edges    int `json:"edges"`     // dependency graph edges
}

// Has reports whether an anomaly of exactly type t was found.
func (r Result) Has(t AnomalyType) bool { return r.Counts[t] > 0 }

// HasBase reports whether an anomaly whose base type is t was found (with
// or without a -realtime / -process suffix).
func (r Result) HasBase(t AnomalyType) bool {
	for k, n := range r.Counts {
		if n > 0 && k.Base() == t {
			return true
		}
	}
	return false
}

// Types returns the sorted distinct anomaly types found.
func (r Result) Types() []AnomalyType {
	out := make([]AnomalyType, 0, len(r.Counts))
	for k := range r.Counts {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// ForbiddenTypes returns the sorted distinct anomaly types that made the
// history invalid.
func (r Result) ForbiddenTypes() []AnomalyType {
	seen := map[AnomalyType]bool{}
	var out []AnomalyType
	for _, a := range r.Anomalies {
		if a.Forbidden && !seen[a.Type] {
			seen[a.Type] = true
			out = append(out, a.Type)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// String renders a human-readable report.
func (r Result) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s: valid=%v txns=%d ok=%d info=%d edges=%d\n", r.Level, r.Valid, r.Txns, r.OKTxns, r.InfoTxns, r.Edges)
	for _, a := range r.Anomalies {
		mark := "allowed"
		if a.Forbidden {
			mark = "FORBIDDEN"
		}
		fmt.Fprintf(&b, "  [%s] %s txns=%v: %s\n", mark, a.Type, a.Txns, a.Explanation)
	}
	return b.String()
}

// CheckSI checks a list-append history against snapshot isolation: G0, G1a,
// G1b, G1c, G-single, G-nonadjacent, lost update and all non-cycle anomalies
// are forbidden; G2-item (write skew) is reported but allowed.
func CheckSI(h History, o Opts) Result { return CheckListAppend(h, SnapshotIsolation, o) }

// CheckSerializable checks a list-append history against serializability:
// every anomaly, including G2-item, is forbidden.
func CheckSerializable(h History, o Opts) Result { return CheckListAppend(h, Serializable, o) }

// CheckListAppend runs the Elle-style list-append analysis at the given
// level.
func CheckListAppend(h History, level Level, o Opts) Result {
	if o.MaxPerType <= 0 {
		o.MaxPerType = 8
	}
	c := &checker{h: h, o: o, counts: map[AnomalyType]int{}, keys: map[string]*keyData{}}
	c.indexWrites()
	c.scanReads()
	c.inferKeyEdges()
	c.orderEdges()
	c.findCycles()

	res := Result{Valid: true, Level: level.String(), Anomalies: c.anomalies, Counts: c.counts, Txns: len(h), Edges: c.nEdges}
	for i := range h {
		switch c.status(i) {
		case OK:
			res.OKTxns++
		case Info:
			res.InfoTxns++
		}
	}
	for t := range c.counts {
		if level.Forbids(t) {
			res.Valid = false
		}
	}
	for i := range res.Anomalies {
		res.Anomalies[i].Forbidden = level.Forbids(res.Anomalies[i].Type)
	}
	return res
}
