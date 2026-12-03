package exec

import (
	"github.com/Otheneus/distsql/pkg/kv/kvapi"
	"github.com/Otheneus/distsql/pkg/sql/catalog"
	"github.com/Otheneus/distsql/pkg/sql/encoding"
	"github.com/Otheneus/distsql/pkg/sql/types"
)

// Span is a key range [Start, End).
type Span struct{ Start, End []byte }

// ScanSpec describes an index scan.
type ScanSpec struct {
	Table *catalog.Table
	Index *catalog.Index
	Cols  []uint32 // column IDs to output
	Spans []Span
	// Reverse scans every span (and the span list) backwards.
	Reverse bool
	// IndexJoin: Index is a secondary index that does not cover Cols; each
	// entry is joined back to the primary index.
	IndexJoin bool
	Limit     int64 // hard row limit, 0 = none
	BatchHint int   // size of the first KV batch, 0 = BatchSize
}

func colTypes(t *catalog.Table, cols []uint32) []types.T {
	ts := make([]types.T, len(cols))
	for i, id := range cols {
		ts[i] = t.Col(id).Type
	}
	return ts
}

// Scan reads rows from KV in batches.
type Scan struct {
	Spec    ScanSpec
	fetch   *catalog.Fetcher
	prim    *catalog.Fetcher
	ts      []types.T
	span    int
	resume  []byte
	started bool
	done    bool
	emitted int64
	kvBatch int
	// KVRows counts KV pairs read (EXPLAIN ANALYZE).
	KVRows int64
}

func NewScan(spec ScanSpec) *Scan {
	s := &Scan{Spec: spec, ts: colTypes(spec.Table, spec.Cols)}
	if spec.IndexJoin {
		s.fetch = catalog.NewFetcher(spec.Table, spec.Index, nil)
		s.prim = catalog.NewFetcher(spec.Table, &spec.Table.PK, spec.Cols)
	} else {
		s.fetch = catalog.NewFetcher(spec.Table, spec.Index, spec.Cols)
	}
	s.kvBatch = BatchSize
	if spec.BatchHint > 0 && spec.BatchHint < BatchSize {
		s.kvBatch = spec.BatchHint
	}
	return s
}

func (s *Scan) Types() []types.T { return s.ts }

func (s *Scan) Next(ctx *Ctx) (*Batch, error) {
	for !s.done {
		if s.span >= len(s.Spec.Spans) {
			s.done = true
			break
		}
		want := s.kvBatch
		if s.Spec.Limit > 0 {
			rem := s.Spec.Limit - s.emitted
			if rem <= 0 {
				s.done = true
				break
			}
			want = int(min(int64(want), rem))
		}
		sp := s.Spec.Spans[s.span]
		if s.Spec.Reverse {
			sp = s.Spec.Spans[len(s.Spec.Spans)-1-s.span]
		}
		lo, hi := sp.Start, sp.End
		var kvs []kvapi.KeyValue
		var err error
		if s.Spec.Reverse {
			if s.started {
				hi = s.resume
			}
			kvs, err = ctx.Txn.ReverseScan(ctx, lo, hi, want)
		} else {
			if s.started {
				lo = s.resume
			}
			kvs, err = ctx.Txn.Scan(ctx, lo, hi, want)
		}
		if err != nil {
			return nil, err
		}
		s.KVRows += int64(len(kvs))
		if len(kvs) < want {
			s.span++
			s.started = false
		} else {
			s.started = true
			last := kvs[len(kvs)-1].Key
			if s.Spec.Reverse {
				s.resume = append([]byte(nil), last...)
			} else {
				s.resume = append(append([]byte(nil), last...), 0)
			}
		}
		s.kvBatch = min(s.kvBatch*2, BatchSize)
		if len(kvs) == 0 {
			continue
		}
		out := NewBatch(s.ts, len(kvs))
		row := make([]types.Datum, len(s.ts))
		for _, kv := range kvs {
			if s.Spec.IndexJoin {
				pk, err := s.fetch.PrimaryKeyOf(kv.Value)
				if err != nil {
					return nil, err
				}
				v, ok, err := ctx.Txn.Get(ctx, pk)
				if err != nil {
					return nil, err
				}
				if !ok {
					continue // entry without row (only possible mid-backfill rollback)
				}
				if err := s.prim.Decode(pk, v, row); err != nil {
					return nil, err
				}
			} else if err := s.fetch.Decode(kv.Key, kv.Value, row); err != nil {
				return nil, err
			}
			out.AppendRow(row)
		}
		s.emitted += int64(out.N)
		if out.N > 0 {
			return out, nil
		}
	}
	return nil, nil
}

// LookupJoin looks up each input row in an index of another table.
type LookupJoin struct {
	Input     Operator
	LeftT     []types.T
	Table     *catalog.Table
	Index     *catalog.Index
	Cols      []uint32 // right-side output columns
	KeyExprs  []Expr   // over the input; one per leading index key column
	IndexJoin bool
	On        Expr // over input cols ++ right cols; may be nil
	LeftOuter bool

	fetch, prim *catalog.Fetcher
	rightT      []types.T
	KVRows      int64
}

func (j *LookupJoin) init() {
	j.rightT = colTypes(j.Table, j.Cols)
	if j.IndexJoin {
		j.fetch = catalog.NewFetcher(j.Table, j.Index, nil)
		j.prim = catalog.NewFetcher(j.Table, &j.Table.PK, j.Cols)
	} else {
		j.fetch = catalog.NewFetcher(j.Table, j.Index, j.Cols)
	}
}

func (j *LookupJoin) Next(ctx *Ctx) (*Batch, error) {
	if j.fetch == nil {
		j.init()
	}
	for {
		in, err := j.Input.Next(ctx)
		if err != nil || in == nil {
			return nil, err
		}
		keys := make([]*Vec, len(j.KeyExprs))
		for i, e := range j.KeyExprs {
			if keys[i], err = e.Eval(ctx, in); err != nil {
				return nil, err
			}
		}
		right := NewBatch(j.rightT, in.N)
		var leftIdx []int
		row := make([]types.Datum, len(j.rightT))
		prefix := j.Table.IndexPrefix(j.Index.ID)
		point := j.Index.ID == catalog.PrimaryIndexID && len(j.KeyExprs) == len(j.Index.KeyCols)
	rows:
		for i := 0; i < in.N; i++ {
			key := append([]byte(nil), prefix...)
			for k, v := range keys {
				d := v.Get(i)
				if d == nil {
					continue rows
				}
				key = catalog.EncodeDatumKey(key, d, j.Index.Desc[k])
			}
			var kvs []kvapi.KeyValue
			if point {
				v, ok, err := ctx.Txn.Get(ctx, key)
				if err != nil {
					return nil, err
				}
				if ok {
					kvs = []kvapi.KeyValue{{Key: key, Value: v}}
				}
			} else if kvs, err = ctx.Txn.Scan(ctx, key, encoding.PrefixEnd(key), 0); err != nil {
				return nil, err
			}
			j.KVRows += int64(len(kvs))
			for _, kv := range kvs {
				if j.IndexJoin {
					pk, err := j.fetch.PrimaryKeyOf(kv.Value)
					if err != nil {
						return nil, err
					}
					v, ok, err := ctx.Txn.Get(ctx, pk)
					if err != nil {
						return nil, err
					}
					if !ok {
						continue
					}
					if err := j.prim.Decode(pk, v, row); err != nil {
						return nil, err
					}
				} else if err := j.fetch.Decode(kv.Key, kv.Value, row); err != nil {
					return nil, err
				}
				right.AppendRow(row)
				leftIdx = append(leftIdx, i)
			}
		}
		out, err := joinOutput(ctx, in, right, leftIdx, nil, j.On, j.LeftOuter, nil)
		if err != nil {
			return nil, err
		}
		if out.N > 0 {
			return out, nil
		}
	}
}

// joinOutput assembles probe ++ build rows for candidate pairs. rightIdx nil
// means right row k pairs with leftIdx[k]. With on != nil the candidates are
// filtered. With leftOuter, probe rows without a surviving match are emitted
// NULL-extended (in probe order). matchedRight, if non-nil, is marked.
func joinOutput(ctx *Ctx, left, right *Batch, leftIdx, rightIdx []int, on Expr, leftOuter bool, matchedRight []bool) (*Batch, error) {
	if rightIdx == nil {
		rightIdx = make([]int, len(leftIdx))
		for i := range rightIdx {
			rightIdx[i] = i
		}
	}
	if on != nil && len(leftIdx) > 0 {
		cand := &Batch{N: len(leftIdx)}
		for _, c := range left.Cols {
			cand.Cols = append(cand.Cols, c.Gather(leftIdx))
		}
		for _, c := range right.Cols {
			cand.Cols = append(cand.Cols, c.Gather(rightIdx))
		}
		v, err := on.Eval(ctx, cand)
		if err != nil {
			return nil, err
		}
		var l2, r2 []int
		for k := range leftIdx {
			if !v.IsNull(k) && v.Bool[k] {
				l2 = append(l2, leftIdx[k])
				r2 = append(r2, rightIdx[k])
			}
		}
		leftIdx, rightIdx = l2, r2
	}
	if matchedRight != nil {
		for _, r := range rightIdx {
			matchedRight[r] = true
		}
	}
	if leftOuter {
		l2 := make([]int, 0, len(leftIdx)+left.N)
		r2 := make([]int, 0, len(leftIdx)+left.N)
		k := 0
		for i := 0; i < left.N; i++ {
			if k < len(leftIdx) && leftIdx[k] == i {
				for k < len(leftIdx) && leftIdx[k] == i {
					l2 = append(l2, i)
					r2 = append(r2, rightIdx[k])
					k++
				}
			} else {
				l2 = append(l2, i)
				r2 = append(r2, -1)
			}
		}
		leftIdx, rightIdx = l2, r2
	}
	out := &Batch{N: len(leftIdx)}
	for _, c := range left.Cols {
		out.Cols = append(out.Cols, c.Gather(leftIdx))
	}
	for _, c := range right.Cols {
		out.Cols = append(out.Cols, c.Gather(rightIdx))
	}
	return out, nil
}
