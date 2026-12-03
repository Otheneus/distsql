package opt

import (
	"bytes"
	"fmt"
	"math"
	"sort"

	"github.com/Otheneus/distsql/pkg/sql/ast"
	"github.com/Otheneus/distsql/pkg/sql/catalog"
	"github.com/Otheneus/distsql/pkg/sql/encoding"
	"github.com/Otheneus/distsql/pkg/sql/exec"
	"github.com/Otheneus/distsql/pkg/sql/types"
)

func (o *Optimizer) scanCols(rel *Rel) (cols []ColID, ids []uint32) {
	for i, c := range rel.Cols {
		if rel.ForMutation || o.used.Has(c) {
			cols = append(cols, c)
			ids = append(ids, rel.ColIDs[i])
		}
	}
	return
}

func covering(t *catalog.Table, x *catalog.Index, ids []uint32) bool {
	for _, id := range ids {
		if !t.Covers(x, id) {
			return false
		}
	}
	return true
}

func publicIndexes(t *catalog.Table) []*catalog.Index {
	out := []*catalog.Index{&t.PK}
	for i := range t.Indexes {
		if t.Indexes[i].State == catalog.Public {
			out = append(out, &t.Indexes[i])
		}
	}
	return out
}

// constraint is the result of matching filters against an index.
type constraint struct {
	spans  []exec.Span
	used   map[*Scalar]bool // filters fully enforced by the spans
	nEq    int              // leading key columns constrained by = / IN
	single int              // leading key columns fixed to exactly one value
	rng    bool             // range on the following column
}

func encKey(d types.Datum, desc bool) []byte { return catalog.EncodeDatumKey(nil, d, desc) }

func cat(p, s []byte) []byte { return append(append([]byte(nil), p...), s...) }

// constrain derives the key spans of index x implied by filters: equality /
// IN on a prefix of the key columns (cross product of values) followed by an
// optional range on the next column.
func (o *Optimizer) constrain(t *catalog.Table, x *catalog.Index, byID map[uint32]ColID, filters []*Scalar) constraint {
	c := constraint{used: map[*Scalar]bool{}}
	prefixes := [][]byte{t.IndexPrefix(x.ID)}
	allSingle := true
	for i, kc := range x.KeyCols {
		col, ok := byID[kc]
		if !ok {
			break
		}
		desc := x.Desc[i]
		var vals [][]byte
		var eqF *Scalar
		for _, f := range filters {
			if cc, op, v, ok := colCmpConst(f); ok && cc == col && op == ast.OpEq {
				vals, eqF = [][]byte{encKey(v, desc)}, f
				break
			}
			if f.Op == OpIn && !f.Not && f.Args[0].Op == OpCol && f.Args[0].Col == col {
				ok := true
				vs := [][]byte{}
				for _, a := range f.Args[1:] {
					if a.Op != OpConst {
						ok = false
						break
					}
					if a.Val != nil {
						vs = append(vs, encKey(a.Val, desc))
					}
				}
				if !ok {
					continue
				}
				sort.Slice(vs, func(i, j int) bool { return bytes.Compare(vs[i], vs[j]) < 0 })
				vals = [][]byte{}
				for _, v := range vs {
					if len(vals) == 0 || !bytes.Equal(vals[len(vals)-1], v) {
						vals = append(vals, v)
					}
				}
				eqF = f
				break
			}
		}
		if eqF != nil && len(prefixes)*len(vals) <= 512 {
			next := make([][]byte, 0, len(prefixes)*len(vals))
			for _, p := range prefixes {
				for _, v := range vals {
					next = append(next, cat(p, v))
				}
			}
			prefixes = next
			c.used[eqF] = true
			c.nEq++
			if len(vals) == 1 && allSingle {
				c.single++
			} else {
				allSingle = false
			}
			continue
		}
		// Range on this column. lo/hi are bounds in key order (so for a DESC
		// column an upper bound on the value bounds the start of the span).
		var lo, hi []byte
		loSet, hiSet := false, false
		for _, f := range filters {
			cc, op, v, ok := colCmpConst(f)
			if !ok || cc != col || op == ast.OpEq || op == ast.OpNe {
				continue
			}
			e := encKey(v, desc)
			lower := op == ast.OpGt || op == ast.OpGe
			incl := op == ast.OpGe || op == ast.OpLe
			if lower != desc {
				k := e
				if !incl {
					k = encoding.PrefixEnd(e)
				}
				if !loSet || bytes.Compare(k, lo) > 0 {
					lo, loSet = k, true
				}
			} else {
				k := e
				if incl {
					k = encoding.PrefixEnd(e)
				}
				if !hiSet || bytes.Compare(k, hi) < 0 {
					hi, hiSet = k, true
				}
			}
			c.used[f] = true
		}
		if loSet || hiSet {
			c.rng = true
			for _, p := range prefixes {
				var sp exec.Span
				switch {
				case loSet:
					sp.Start = cat(p, lo)
				case desc:
					sp.Start = p
				default: // NULLs sort first ascending: skip them
					sp.Start = encoding.PrefixEnd(cat(p, []byte{0x00}))
				}
				switch {
				case hiSet:
					sp.End = cat(p, hi)
				case desc: // NULLs sort last descending
					sp.End = cat(p, []byte{0xff})
				default:
					sp.End = encoding.PrefixEnd(p)
				}
				if bytes.Compare(sp.Start, sp.End) < 0 {
					c.spans = append(c.spans, sp)
				}
			}
			return c
		}
		break
	}
	for _, p := range prefixes {
		c.spans = append(c.spans, exec.Span{Start: p, End: encoding.PrefixEnd(p)})
	}
	return c
}

func reverseOrder(o []Ordering) []Ordering {
	out := make([]Ordering, len(o))
	for i, x := range o {
		out[i] = Ordering{Col: x.Col, Desc: !x.Desc, NullsFirst: !x.NullsFirst}
	}
	return out
}

// scanPlans enumerates the access paths of a base table (primary index and
// every public secondary index, forward or reverse, covering or with an
// index join) and records the cheapest overall and the cheapest providing
// the required ordering.
func (o *Optimizer) scanPlans(l *leaf, req []Ordering) {
	rel := l.rel
	t := rel.Table
	byID := map[uint32]ColID{}
	for i, c := range rel.Cols {
		byID[rel.ColIDs[i]] = c
	}
	cols, ids := o.scanCols(rel)
	trows, _ := o.tableStats(t)
	outRows := math.Max(trows*o.selAll(l.filters), 0.01)
	for _, x := range publicIndexes(t) {
		c := o.constrain(t, x, byID, l.filters)
		constrained := c.nEq > 0 || c.rng
		cov := covering(t, x, ids)
		var ord []Ordering
		cst := ColSet{}
		keyCols, descs := x.KeyCols, x.Desc
		if x.ID != catalog.PrimaryIndexID && !x.Unique {
			keyCols = append(append([]uint32{}, keyCols...), t.PK.KeyCols...)
			descs = append(append([]bool{}, descs...), t.PK.Desc...)
		}
		for i, kc := range keyCols {
			col, ok := byID[kc]
			if !ok {
				break
			}
			if i < c.single {
				cst.Add(col)
				continue
			}
			ord = append(ord, Ordering{Col: col, Desc: descs[i], NullsFirst: !descs[i]})
		}
		var usedF, rest []*Scalar
		for _, f := range l.filters {
			if c.used[f] {
				usedF = append(usedF, f)
			} else {
				rest = append(rest, f)
			}
		}
		scanned := math.Max(trows*o.selAll(usedF), 0.01)
		if (x.Unique || x.ID == catalog.PrimaryIndexID) && c.nEq == len(x.KeyCols) {
			scanned = math.Min(scanned, float64(len(c.spans)))
		}
		scanned = math.Max(scanned, outRows)
		perRow := 1.0
		if x.ID != catalog.PrimaryIndexID {
			perRow = 0.9 // index entries are narrower than rows
			if !cov {
				perRow = 5 // plus a point lookup into the primary index per row
			}
		}
		mk := func(reverse bool) *Plan {
			p := &Plan{Op: PScan, Table: t, Index: x, Alias: rel.Alias, Cols: cols, ScanCols: ids, Spans: c.spans,
				IndexJoin: !cov, Reverse: reverse, Rows: scanned, Cost: 0.5 + scanned*perRow, Order: ord, Const: cst}
			if reverse {
				p.Order = reverseOrder(ord)
			}
			p = o.filter(p, rest)
			p.Rows = outRows
			return p
		}
		fwd := mk(false)
		fwdOK := len(req) > 0 && satisfies(fwd, req)
		var rev *Plan
		if len(req) > 0 && !fwdOK {
			if r := mk(true); satisfies(r, req) {
				rev = r
			}
		}
		if x.ID != catalog.PrimaryIndexID && !constrained && !cov && !fwdOK && rev == nil {
			continue // an unconstrained non-covering index scan is never useful
		}
		for _, p := range []*Plan{fwd, rev} {
			if p == nil {
				continue
			}
			if l.best == nil || p.Cost < l.best.Cost {
				l.best = p
			}
			if len(req) > 0 && satisfies(p, req) && (l.ordered == nil || p.Cost < l.ordered.Cost) {
				l.ordered = p
			}
		}
	}
}

// lookupJoins builds lookup-join candidates from left into the table of lf:
// a prefix of an index's key columns must be bound by equi-join predicates
// (at least one) or constants.
func (o *Optimizer) lookupJoins(left *Plan, lf *leaf, on []*Scalar, lc ColSet, outer bool, rows float64) []*Plan {
	rel := lf.rel
	t := rel.Table
	byID := map[uint32]ColID{}
	for i, c := range rel.Cols {
		byID[rel.ColIDs[i]] = c
	}
	cols, ids := o.scanCols(rel)
	trows, _ := o.tableStats(t)
	var out []*Plan
	for _, x := range publicIndexes(t) {
		var keys []*Scalar
		usedF := map[*Scalar]bool{}
		fromJoin := false
		per := trows
		for _, kc := range x.KeyCols {
			col, ok := byID[kc]
			if !ok {
				break
			}
			var key *Scalar
			for _, f := range on {
				if f.Op != OpCmp || f.BinOp != ast.OpEq || usedF[f] || f.hasSubquery() {
					continue
				}
				a, b := f.Args[0], f.Args[1]
				if b.Op == OpCol && b.Col == col {
					a, b = b, a
				}
				if bc := b.cols(); a.Op == OpCol && a.Col == col && len(bc) > 0 && bc.SubsetOf(lc) &&
					b.T.Phys() == a.T.Phys() {
					key, fromJoin = b, true
					usedF[f] = true
					break
				}
			}
			if key == nil {
				for _, f := range lf.filters {
					if c, op, v, ok := colCmpConst(f); ok && c == col && op == ast.OpEq {
						key = constOf(v, o.MD.Type(col))
						usedF[f] = true
						break
					}
				}
			}
			if key == nil {
				break
			}
			keys = append(keys, key)
			per /= o.ndv(col)
		}
		if !fromJoin {
			continue
		}
		if (x.Unique || x.ID == catalog.PrimaryIndexID) && len(keys) == len(x.KeyCols) {
			per = math.Min(per, 1)
		}
		per = math.Max(per, 0.001)
		var rest []*Scalar
		for _, f := range on {
			if !usedF[f] {
				rest = append(rest, f)
			}
		}
		for _, f := range lf.filters {
			if !usedF[f] {
				rest = append(rest, f)
			}
		}
		cov := covering(t, x, ids)
		lk := 1.0
		if !cov {
			lk = 5
		}
		kind := exec.InnerJoin
		if outer {
			kind = exec.LeftOuterJoin
		}
		out = append(out, &Plan{Op: PLookupJoin, In: []*Plan{left}, Cols: append(append([]ColID{}, left.Cols...), cols...),
			Table: t, Index: x, Alias: rel.Alias, ScanCols: ids, IndexJoin: !cov, LeftKeys: keys, Filters: rest,
			JoinKind: kind, Order: left.Order, Const: left.Const, Rows: rows,
			Cost: left.Cost + left.Rows*(2+per*lk) + rows*0.1})
	}
	return out
}

func (p *Plan) describe(md *Metadata) string {
	fl := func(fs []*Scalar) string { return andOf(fs).Format(md) }
	switch p.Op {
	case PScan:
		s := fmt.Sprintf("scan %s@%s spans=%d", p.Table.Name, p.Index.Name, len(p.Spans))
		if len(p.Spans) == 1 && bytes.Equal(p.Spans[0].Start, p.Table.IndexPrefix(p.Index.ID)) {
			s = fmt.Sprintf("scan %s@%s full", p.Table.Name, p.Index.Name)
		}
		if p.Reverse {
			s += " reverse"
		}
		if p.IndexJoin {
			s += " +index-join"
		}
		if p.HardLimit > 0 {
			s += fmt.Sprintf(" limit=%d", p.HardLimit)
		}
		return s
	case PFilter:
		return "filter " + fl(p.Filters)
	case PProject:
		return "project"
	case PHashJoin:
		s := "hash-join (" + p.JoinKind.String() + ")"
		if len(p.LeftKeys) == 0 {
			s = "cross-join (" + p.JoinKind.String() + ")"
		}
		for i := range p.LeftKeys {
			s += " " + p.LeftKeys[i].Format(md) + "=" + p.RightKeys[i].Format(md)
		}
		if len(p.Filters) > 0 {
			s += " on " + fl(p.Filters)
		}
		return s
	case PLookupJoin:
		s := fmt.Sprintf("lookup-join (%s) %s@%s keys=[", p.JoinKind, p.Table.Name, p.Index.Name)
		for i, k := range p.LeftKeys {
			if i > 0 {
				s += ", "
			}
			s += k.Format(md)
		}
		s += "]"
		if p.IndexJoin {
			s += " +index-join"
		}
		if len(p.Filters) > 0 {
			s += " on " + fl(p.Filters)
		}
		return s
	case PHashAgg:
		return fmt.Sprintf("hash-aggregate groups=%d aggs=%d", len(p.GroupExprs), len(p.Aggs))
	case PDistinct:
		return "distinct"
	case PSort:
		if p.TopK > 0 {
			return fmt.Sprintf("top-k k=%d", p.TopK)
		}
		return "sort"
	case PLimit:
		return fmt.Sprintf("limit %d offset %d", p.Limit, p.Offset)
	case PSetOp:
		return "set-op " + setOpName(p.SetKind)
	case PValues:
		return fmt.Sprintf("values rows=%d", len(p.ValRows))
	}
	return "?"
}

// Explain renders the plan tree, one node per line, with estimated rows and
// cost. With analyze, actual row counts and time of a finished execution are
// appended.
func (p *Plan) Explain(md *Metadata, analyze bool) []string {
	var out []string
	var walk func(p *Plan, depth int)
	walk = func(p *Plan, depth int) {
		line := ""
		for i := 0; i < depth; i++ {
			line += "  "
		}
		line += fmt.Sprintf("%s  (rows=%.0f cost=%.1f)", p.describe(md), math.Ceil(p.Rows), p.Cost)
		if analyze && p.stats != nil {
			line += fmt.Sprintf(" (actual rows=%d time=%s)", p.stats.Rows, p.stats.Dur.Round(1000))
			if p.scan != nil {
				line += fmt.Sprintf(" (kv rows=%d)", p.scan.KVRows)
			}
		}
		out = append(out, line)
		for _, c := range p.In {
			walk(c, depth+1)
		}
	}
	walk(p, 0)
	return out
}
