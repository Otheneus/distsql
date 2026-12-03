package catalog

import (
	"encoding/binary"
	"math"

	"github.com/Otheneus/distsql/pkg/sql/encoding"
	"github.com/Otheneus/distsql/pkg/sql/types"
)

const (
	sysPrefix   byte = 0x70
	tablePrefix byte = 0x80
	valSentinel byte = 0x01
)

func dir(desc bool) encoding.Dir {
	if desc {
		return encoding.Desc
	}
	return encoding.Asc
}

// EncodeDatumKey appends the order-preserving encoding of d.
func EncodeDatumKey(b []byte, d types.Datum, desc bool) []byte {
	switch x := d.(type) {
	case nil:
		return encoding.EncodeNull(b, dir(desc))
	case int64:
		return encoding.EncodeInt(b, x, dir(desc))
	case float64:
		return encoding.EncodeFloat(b, x, dir(desc))
	case string:
		return encoding.EncodeBytes(b, []byte(x), dir(desc))
	case bool:
		return encoding.EncodeBool(b, x, dir(desc))
	}
	panic("catalog: bad datum")
}

// DecodeDatumKey decodes one key column of type t.
func DecodeDatumKey(b []byte, t types.T, desc bool) ([]byte, types.Datum, error) {
	d := dir(desc)
	if rest, null := encoding.DecodeNull(b, d); null {
		return rest, nil, nil
	}
	switch t.Phys() {
	case types.PhysI64:
		rest, v, err := encoding.DecodeInt(b, d)
		return rest, v, err
	case types.PhysF64:
		rest, v, err := encoding.DecodeFloat(b, d)
		return rest, v, err
	case types.PhysStr:
		rest, v, err := encoding.DecodeBytes(b, d)
		return rest, string(v), err
	case types.PhysBool:
		rest, v, err := encoding.DecodeBool(b, d)
		return rest, v, err
	}
	return nil, nil, encoding.ErrCorrupt
}

// TablePrefix is the prefix of every key of the table.
func TablePrefix(id uint64) []byte {
	return encoding.EncodeUvarint([]byte{tablePrefix}, id)
}

// IndexPrefix is the prefix of every key of one index.
func IndexPrefix(tableID uint64, indexID uint32) []byte {
	return encoding.EncodeUvarint(TablePrefix(tableID), uint64(indexID))
}

func (t *Table) IndexPrefix(indexID uint32) []byte { return IndexPrefix(t.ID, indexID) }

// EncodePKSuffix encodes the primary key columns of row (aligned with
// t.Columns).
func (t *Table) EncodePKSuffix(b []byte, row []types.Datum) []byte {
	for i, id := range t.PK.KeyCols {
		b = EncodeDatumKey(b, row[t.ColPos(id)], t.PK.Desc[i])
	}
	return b
}

// PrimaryKey returns the full primary index key of row.
func (t *Table) PrimaryKey(row []types.Datum) []byte {
	return t.EncodePKSuffix(t.IndexPrefix(PrimaryIndexID), row)
}

const (
	vInt   = 1
	vFloat = 2
	vBytes = 3
	vTrue  = 4
	vFalse = 5
)

func appendValCol(b []byte, id uint32, d types.Datum) []byte {
	b = binary.AppendUvarint(b, uint64(id))
	switch x := d.(type) {
	case int64:
		b = append(b, vInt)
		b = binary.AppendVarint(b, x)
	case float64:
		b = append(b, vFloat)
		b = binary.BigEndian.AppendUint64(b, math.Float64bits(x))
	case string:
		b = append(b, vBytes)
		b = binary.AppendUvarint(b, uint64(len(x)))
		b = append(b, x...)
	case bool:
		if x {
			b = append(b, vTrue)
		} else {
			b = append(b, vFalse)
		}
	}
	return b
}

// decodeValCols walks (colID, value) tuples calling fn for each.
func decodeValCols(b []byte, fn func(id uint32, d types.Datum)) error {
	for len(b) > 0 {
		id, n := binary.Uvarint(b)
		if n <= 0 || len(b) <= n {
			return encoding.ErrCorrupt
		}
		tag := b[n]
		b = b[n+1:]
		switch tag {
		case vInt:
			v, n := binary.Varint(b)
			if n <= 0 {
				return encoding.ErrCorrupt
			}
			b = b[n:]
			fn(uint32(id), v)
		case vFloat:
			if len(b) < 8 {
				return encoding.ErrCorrupt
			}
			fn(uint32(id), math.Float64frombits(binary.BigEndian.Uint64(b)))
			b = b[8:]
		case vBytes:
			l, n := binary.Uvarint(b)
			if n <= 0 || uint64(len(b)-n) < l {
				return encoding.ErrCorrupt
			}
			fn(uint32(id), string(b[n:n+int(l)]))
			b = b[n+int(l):]
		case vTrue:
			fn(uint32(id), true)
		case vFalse:
			fn(uint32(id), false)
		default:
			return encoding.ErrCorrupt
		}
	}
	return nil
}

// EncodeRowValue encodes the non-PK columns of row. DELETE_ONLY columns are
// not written.
func (t *Table) EncodeRowValue(row []types.Datum) []byte {
	b := []byte{valSentinel}
	for i := range t.Columns {
		c := &t.Columns[i]
		if row[i] == nil || c.State == DeleteOnly || t.IsPKCol(c.ID) {
			continue
		}
		b = appendValCol(b, c.ID, row[i])
	}
	return b
}

// IndexEntry returns the key and value of row's entry in secondary index x.
func (t *Table) IndexEntry(x *Index, row []types.Datum) (key, val []byte) {
	key = t.IndexPrefix(x.ID)
	hasNull := false
	for i, id := range x.KeyCols {
		d := row[t.ColPos(id)]
		if d == nil {
			hasNull = true
		}
		key = EncodeDatumKey(key, d, x.Desc[i])
	}
	pk := t.EncodePKSuffix(nil, row)
	if !x.Unique || hasNull {
		key = append(key, pk...)
	}
	val = []byte{valSentinel}
	val = binary.AppendUvarint(val, uint64(len(pk)))
	val = append(val, pk...)
	for _, id := range x.Storing {
		p := t.ColPos(id)
		if p < 0 || row[p] == nil || t.Columns[p].State == DeleteOnly {
			continue
		}
		val = appendValCol(val, id, row[p])
	}
	return key, val
}

// EntryPK extracts the encoded PK suffix from a secondary index value.
func EntryPK(val []byte) ([]byte, []byte, error) {
	if len(val) < 2 || val[0] != valSentinel {
		return nil, nil, encoding.ErrCorrupt
	}
	l, n := binary.Uvarint(val[1:])
	if n <= 0 || uint64(len(val)-1-n) < l {
		return nil, nil, encoding.ErrCorrupt
	}
	return val[1+n : 1+n+int(l)], val[1+n+int(l):], nil
}

// Fetcher decodes KVs of one index into datums for a chosen set of columns.
type Fetcher struct {
	T     *Table
	Index *Index
	Cols  []uint32       // wanted column IDs, output order
	out   map[uint32]int // col id -> output position
}

func NewFetcher(t *Table, x *Index, cols []uint32) *Fetcher {
	f := &Fetcher{T: t, Index: x, Cols: cols, out: make(map[uint32]int, len(cols))}
	for i, c := range cols {
		f.out[c] = i
	}
	return f
}

func (f *Fetcher) decodeKeyCols(b []byte, x *Index, out []types.Datum) ([]byte, error) {
	for i, id := range x.KeyCols {
		c := f.T.Col(id)
		if c == nil {
			return nil, encoding.ErrCorrupt
		}
		rest, d, err := DecodeDatumKey(b, c.Type, x.Desc[i])
		if err != nil {
			return nil, err
		}
		b = rest
		if p, ok := f.out[id]; ok {
			out[p] = d
		}
	}
	return b, nil
}

// Decode fills out (len(f.Cols)) from one KV of the index.
func (f *Fetcher) Decode(key, val []byte, out []types.Datum) error {
	for i := range out {
		out[i] = nil
	}
	plen := len(f.T.IndexPrefix(f.Index.ID))
	if len(key) < plen {
		return encoding.ErrCorrupt
	}
	if _, err := f.decodeKeyCols(key[plen:], f.Index, out); err != nil {
		return err
	}
	set := func(id uint32, d types.Datum) {
		if p, ok := f.out[id]; ok {
			out[p] = d
		}
	}
	if f.Index.ID == PrimaryIndexID {
		if len(val) < 1 || val[0] != valSentinel {
			return encoding.ErrCorrupt
		}
		return decodeValCols(val[1:], set)
	}
	pk, rest, err := EntryPK(val)
	if err != nil {
		return err
	}
	if _, err := f.decodeKeyCols(pk, &f.T.PK, out); err != nil {
		return err
	}
	return decodeValCols(rest, set)
}

// PrimaryKeyOf returns the primary index key for a secondary index entry.
func (f *Fetcher) PrimaryKeyOf(val []byte) ([]byte, error) {
	pk, _, err := EntryPK(val)
	if err != nil {
		return nil, err
	}
	return append(f.T.IndexPrefix(PrimaryIndexID), pk...), nil
}
