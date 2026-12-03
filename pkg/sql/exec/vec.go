// Package exec is the vectorized execution engine: typed column vectors with
// null bitmaps, batch-at-a-time expressions and operators.
package exec

import (
	"context"
	"time"

	"github.com/Otheneus/distsql/pkg/kv/kvapi"
	"github.com/Otheneus/distsql/pkg/sql/types"
)

// BatchSize is the target number of rows per batch.
const BatchSize = 1024

// Nulls is a null bitmap.
type Nulls struct {
	bits []uint64
	n    int
}

func (n *Nulls) Get(i int) bool {
	w := i >> 6
	return w < len(n.bits) && n.bits[w]&(1<<(uint(i)&63)) != 0
}

func (n *Nulls) Set(i int) {
	w := i >> 6
	for w >= len(n.bits) {
		n.bits = append(n.bits, 0)
	}
	if n.bits[w]&(1<<(uint(i)&63)) == 0 {
		n.bits[w] |= 1 << (uint(i) & 63)
		n.n++
	}
}

// Any reports whether any null is set.
func (n *Nulls) Any() bool { return n.n > 0 }

// Vec is a typed column vector. Exactly one of the slices is used, chosen by
// T.Phys(); for PhysNone (untyped NULL) every row is NULL. A Vec may be
// longer than the batch it belongs to; Batch.N is authoritative.
type Vec struct {
	T     types.T
	Nulls Nulls
	I64   []int64
	F64   []float64
	Str   []string
	Bool  []bool
	n     int
}

func NewVec(t types.T, capacity int) *Vec {
	v := &Vec{T: t}
	switch t.Phys() {
	case types.PhysI64:
		v.I64 = make([]int64, 0, capacity)
	case types.PhysF64:
		v.F64 = make([]float64, 0, capacity)
	case types.PhysStr:
		v.Str = make([]string, 0, capacity)
	case types.PhysBool:
		v.Bool = make([]bool, 0, capacity)
	}
	return v
}

func (v *Vec) Len() int { return v.n }

func (v *Vec) AppendNull() {
	v.Nulls.Set(v.n)
	switch v.T.Phys() {
	case types.PhysI64:
		v.I64 = append(v.I64, 0)
	case types.PhysF64:
		v.F64 = append(v.F64, 0)
	case types.PhysStr:
		v.Str = append(v.Str, "")
	case types.PhysBool:
		v.Bool = append(v.Bool, false)
	}
	v.n++
}

// Append adds a datum (must match the physical type, or be nil).
func (v *Vec) Append(d types.Datum) {
	switch x := d.(type) {
	case nil:
		v.AppendNull()
		return
	case int64:
		v.I64 = append(v.I64, x)
	case float64:
		v.F64 = append(v.F64, x)
	case string:
		v.Str = append(v.Str, x)
	case bool:
		v.Bool = append(v.Bool, x)
	}
	v.n++
}

// AppendFrom appends row i of src (same physical type).
func (v *Vec) AppendFrom(src *Vec, i int) {
	if src.Nulls.Get(i) || src.T.Phys() == types.PhysNone {
		v.AppendNull()
		return
	}
	switch v.T.Phys() {
	case types.PhysI64:
		v.I64 = append(v.I64, src.I64[i])
	case types.PhysF64:
		v.F64 = append(v.F64, src.F64[i])
	case types.PhysStr:
		v.Str = append(v.Str, src.Str[i])
	case types.PhysBool:
		v.Bool = append(v.Bool, src.Bool[i])
	default:
		v.Nulls.Set(v.n)
	}
	v.n++
}

// Get returns row i as a datum.
func (v *Vec) Get(i int) types.Datum {
	if v.Nulls.Get(i) {
		return nil
	}
	switch v.T.Phys() {
	case types.PhysI64:
		return v.I64[i]
	case types.PhysF64:
		return v.F64[i]
	case types.PhysStr:
		return v.Str[i]
	case types.PhysBool:
		return v.Bool[i]
	}
	return nil
}

func (v *Vec) IsNull(i int) bool { return v.T.Phys() == types.PhysNone || v.Nulls.Get(i) }

// Gather returns a new vector with the rows idx (idx < 0 yields NULL).
func (v *Vec) Gather(idx []int) *Vec {
	out := NewVec(v.T, len(idx))
	for _, i := range idx {
		if i < 0 {
			out.AppendNull()
		} else {
			out.AppendFrom(v, i)
		}
	}
	return out
}

// Batch is a set of equally long column vectors.
type Batch struct {
	Cols []*Vec
	N    int
}

// Gather selects rows of all columns.
func (b *Batch) Gather(idx []int) *Batch {
	out := &Batch{Cols: make([]*Vec, len(b.Cols)), N: len(idx)}
	for i, c := range b.Cols {
		out.Cols[i] = c.Gather(idx)
	}
	return out
}

// Row returns row i as datums.
func (b *Batch) Row(i int) []types.Datum {
	r := make([]types.Datum, len(b.Cols))
	for j, c := range b.Cols {
		r[j] = c.Get(i)
	}
	return r
}

// NewBatch makes an empty batch with the given column types.
func NewBatch(ts []types.T, capacity int) *Batch {
	b := &Batch{Cols: make([]*Vec, len(ts))}
	for i, t := range ts {
		b.Cols[i] = NewVec(t, capacity)
	}
	return b
}

// AppendRow appends datums to every column.
func (b *Batch) AppendRow(row []types.Datum) {
	for i, c := range b.Cols {
		c.Append(row[i])
	}
	b.N++
}

// BatchFromRows builds a batch from datum rows.
func BatchFromRows(ts []types.T, rows [][]types.Datum) *Batch {
	b := NewBatch(ts, len(rows))
	for _, r := range rows {
		b.AppendRow(r)
	}
	return b
}

// Ctx is the per-statement execution context.
type Ctx struct {
	context.Context
	Txn      kvapi.Txn
	Now      time.Time
	Database string
	User     string
	PID      uint32
	// Setting returns a session variable (current_setting()).
	Setting func(name string) (string, bool)
	// UniqueRowID generates a cluster-unique increasing int (unique_rowid()).
	UniqueRowID func() int64
}

// Operator produces batches; Next returns nil at end of stream.
type Operator interface {
	Next(ctx *Ctx) (*Batch, error)
}

// Drain reads an operator to completion.
func Drain(ctx *Ctx, op Operator) ([]*Batch, error) {
	var out []*Batch
	for {
		b, err := op.Next(ctx)
		if err != nil {
			return nil, err
		}
		if b == nil {
			return out, nil
		}
		if b.N > 0 {
			out = append(out, b)
		}
	}
}

// Stats wraps an operator and records actual rows and time (EXPLAIN ANALYZE).
type Stats struct {
	Op      Operator
	Rows    int64
	Batches int64
	Dur     time.Duration
}

func (s *Stats) Next(ctx *Ctx) (*Batch, error) {
	t := time.Now()
	b, err := s.Op.Next(ctx)
	s.Dur += time.Since(t)
	if b != nil {
		s.Rows += int64(b.N)
		s.Batches++
	}
	return b, err
}
