// Package catalog holds table/index descriptors, their KV storage, the SQL
// row <-> KV encoding, descriptor leases and table statistics.
//
// Key space (all SQL keys are user keys of the KV layer; the KV layer
// reserves first bytes below 0x20, so every SQL key starts at 0x70 or above):
//
//	0x70 'd' <uvarint id>                      table descriptor (JSON)
//	0x70 'n' <name>                            namespace: table name -> id
//	0x70 'i'                                   descriptor ID allocator
//	0x70 'l' <uvarint id> <uvarint ver> <inst> descriptor lease -> expiration
//	0x70 's' <uvarint id>                      table statistics (JSON)
//	0x80 <uvarint tableID> <uvarint indexID> <key cols>   rows / index entries
//
// Primary index (index ID 1): key = PK columns, value = 0x01 + non-PK columns
// as (uvarint column ID, tag, payload) tuples; NULLs are omitted. Column IDs
// are never reused, so ADD/DROP COLUMN do not rewrite other columns.
//
// Secondary index: non-unique key = index cols + PK cols; unique key = index
// cols only (plus PK cols if any index col is NULL, since NULLs never
// conflict). Value = 0x01 + uvarint len + encoded PK cols + STORING columns.
package catalog

import (
	"github.com/Otheneus/distsql/pkg/sql/types"
)

// State of a column or index during an online schema change.
type State int

const (
	Public     State = iota // readable and writable
	DeleteOnly              // writers only remove it
	WriteOnly               // writers maintain it, readers do not see it
)

func (s State) String() string {
	switch s {
	case DeleteOnly:
		return "DELETE_ONLY"
	case WriteOnly:
		return "WRITE_ONLY"
	}
	return "PUBLIC"
}

type Column struct {
	ID       uint32
	Name     string
	Type     types.T
	Nullable bool
	Default  string `json:",omitempty"` // SQL expression text
	Hidden   bool   `json:",omitempty"` // implicit rowid
	State    State
	Dropping bool `json:",omitempty"`
}

type Index struct {
	ID       uint32
	Name     string
	Unique   bool
	KeyCols  []uint32
	Desc     []bool
	Storing  []uint32 `json:",omitempty"`
	State    State
	Dropping bool `json:",omitempty"`
}

const PrimaryIndexID = 1

type Table struct {
	ID          uint64
	Name        string
	Version     uint64
	Columns     []Column
	NextColID   uint32
	PK          Index
	Indexes     []Index
	NextIndexID uint32
	Dropped     bool `json:",omitempty"`

	colPos map[uint32]int // lazily built; descriptors are immutable once published
}

// Init builds lookup tables; must be called after decoding/constructing.
func (t *Table) Init() *Table {
	t.colPos = make(map[uint32]int, len(t.Columns))
	for i := range t.Columns {
		t.colPos[t.Columns[i].ID] = i
	}
	return t
}

// Clone returns a deep copy for mutation.
func (t *Table) Clone() *Table {
	c := *t
	c.Columns = append([]Column(nil), t.Columns...)
	c.PK = cloneIndex(t.PK)
	c.Indexes = make([]Index, len(t.Indexes))
	for i := range t.Indexes {
		c.Indexes[i] = cloneIndex(t.Indexes[i])
	}
	return c.Init()
}

func cloneIndex(x Index) Index {
	x.KeyCols = append([]uint32(nil), x.KeyCols...)
	x.Desc = append([]bool(nil), x.Desc...)
	x.Storing = append([]uint32(nil), x.Storing...)
	return x
}

// ColPos returns the position of column id in t.Columns, or -1.
func (t *Table) ColPos(id uint32) int {
	if p, ok := t.colPos[id]; ok {
		return p
	}
	return -1
}

func (t *Table) Col(id uint32) *Column {
	if p := t.ColPos(id); p >= 0 {
		return &t.Columns[p]
	}
	return nil
}

// ColByName finds a column in any state.
func (t *Table) ColByName(name string) *Column {
	for i := range t.Columns {
		if t.Columns[i].Name == name {
			return &t.Columns[i]
		}
	}
	return nil
}

// PublicCol finds a public column by name.
func (t *Table) PublicCol(name string) *Column {
	if c := t.ColByName(name); c != nil && c.State == Public {
		return c
	}
	return nil
}

func (t *Table) IsPKCol(id uint32) bool {
	for _, k := range t.PK.KeyCols {
		if k == id {
			return true
		}
	}
	return false
}

// IndexByName finds a secondary index in any state.
func (t *Table) IndexByName(name string) *Index {
	for i := range t.Indexes {
		if t.Indexes[i].Name == name {
			return &t.Indexes[i]
		}
	}
	return nil
}

func (t *Table) IndexByID(id uint32) *Index {
	if id == PrimaryIndexID {
		return &t.PK
	}
	for i := range t.Indexes {
		if t.Indexes[i].ID == id {
			return &t.Indexes[i]
		}
	}
	return nil
}

// HasMutation reports whether a schema change is in flight.
func (t *Table) HasMutation() bool {
	for i := range t.Columns {
		if t.Columns[i].State != Public {
			return true
		}
	}
	for i := range t.Indexes {
		if t.Indexes[i].State != Public {
			return true
		}
	}
	return false
}

// Covers reports whether index x can produce column id without consulting
// the primary index.
func (t *Table) Covers(x *Index, id uint32) bool {
	if x.ID == PrimaryIndexID {
		return true
	}
	for _, k := range x.KeyCols {
		if k == id {
			return true
		}
	}
	for _, k := range x.Storing {
		if k == id {
			return true
		}
	}
	return t.IsPKCol(id)
}
