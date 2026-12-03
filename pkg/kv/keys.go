package kv

import (
	"bytes"
	"encoding/binary"

	"github.com/Otheneus/distsql/pkg/mvcc"
	"github.com/Otheneus/distsql/pkg/storage"
)

// Global (replicated, MVCC) key space:
//
//	"\x00meta/<range end key>"  range descriptors (addressing index)
//	"\x00sys/..."               system keys (range ID allocator)
//	[UserKeyMin, KeyMax)        user keys (SQL: "/t/...")
//
// Everything below UserKeyMin always lives in range 1 (split keys must
// be >= UserKeyMin), so the meta index can be found without the index.
var (
	KeyMin     = []byte{}
	KeyMax     = []byte{0xff, 0xff}
	UserKeyMin = []byte{0x01}

	metaPrefix    = []byte("\x00meta/")
	metaMax       = []byte("\x00meta0")
	sysRangeIDKey = []byte("\x00sys/rangeid")
)

// MetaKey is the meta-index key of the range ending at endKey.
func MetaKey(endKey []byte) []byte {
	return append(append([]byte{}, metaPrefix...), endKey...)
}

func keyNext(k []byte) []byte { return mvcc.KeyNext(k) }

func minKey(a, b []byte) []byte {
	if bytes.Compare(a, b) <= 0 {
		return a
	}
	return b
}

func maxKey(a, b []byte) []byte {
	if bytes.Compare(a, b) >= 0 {
		return a
	}
	return b
}

// Node-local engine keys (not replicated as such; written by the state
// machine). mvcc owns the 'm' and 't' prefixes, Raft owns "/raft/".
//
//	'r' <rangeID BE8> 'd'   range descriptor (authoritative copy)
//	'r' <rangeID BE8> 'a'   applied state: applied index, lease
//	'r' <rangeID BE8> 'p'   initial Raft peers (split / bootstrap)
const rangeLocalPrefix byte = 'r'

func rangeLocalKey(id RangeID, suffix byte) []byte {
	k := make([]byte, 0, 10)
	k = append(k, rangeLocalPrefix)
	k = binary.BigEndian.AppendUint64(k, uint64(id))
	return append(k, suffix)
}

func rangeDescKey(id RangeID) []byte  { return rangeLocalKey(id, 'd') }
func rangeStateKey(id RangeID) []byte { return rangeLocalKey(id, 'a') }
func rangePeersKey(id RangeID) []byte { return rangeLocalKey(id, 'p') }

// Lease names the replica allowed to evaluate requests. Seq increases
// with every acquisition; commands evaluated under an older lease are
// rejected at apply time.
type Lease struct {
	Seq    uint64
	Holder NodeID
}

func encodeState(applied uint64, l Lease) []byte {
	b := make([]byte, 24)
	binary.BigEndian.PutUint64(b, applied)
	binary.BigEndian.PutUint64(b[8:], l.Seq)
	binary.BigEndian.PutUint64(b[16:], l.Holder)
	return b
}

func decodeState(b []byte) (applied uint64, l Lease) {
	if len(b) != 24 {
		return 0, Lease{}
	}
	return binary.BigEndian.Uint64(b), Lease{Seq: binary.BigEndian.Uint64(b[8:]), Holder: binary.BigEndian.Uint64(b[16:])}
}

func encodePeers(ids []NodeID) []byte {
	b := make([]byte, 0, 8*len(ids))
	for _, id := range ids {
		b = binary.BigEndian.AppendUint64(b, id)
	}
	return b
}

func decodePeers(b []byte) []NodeID {
	var ids []NodeID
	for ; len(b) >= 8; b = b[8:] {
		ids = append(ids, binary.BigEndian.Uint64(b))
	}
	return ids
}

// dataSpans returns the engine key spans holding the replicated data of
// the user key span [lo, hi): MVCC versions/intents and txn records.
func dataSpans(lo, hi []byte) [2][2][]byte {
	if lo == nil {
		lo = KeyMin
	}
	mlo, mhi := mvcc.EncodeSpan(lo, hi)
	tlo, thi := mvcc.TxnRecordSpan(lo, hi)
	return [2][2][]byte{{mlo, mhi}, {tlo, thi}}
}

// clearSpan adds deletions of every engine key in [lo, hi) to b.
func clearSpan(r storage.Reader, b *storage.Batch, lo, hi []byte) {
	it := r.NewIter(lo, hi)
	defer it.Close()
	for it.First(); it.Valid(); it.Next() {
		b.Delete(it.Key())
	}
}

func prefixEnd(p []byte) []byte {
	e := append([]byte{}, p...)
	for i := len(e) - 1; i >= 0; i-- {
		if e[i] != 0xff {
			e[i]++
			return e[:i+1]
		}
	}
	return nil
}
