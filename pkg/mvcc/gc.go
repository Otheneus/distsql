package mvcc

import (
	"bytes"

	"github.com/Otheneus/distsql/pkg/hlc"
)

// GCStats reports what a GC pass removed.
type GCStats struct {
	KeysScanned     int
	VersionsRemoved int
	KeysRemoved     int // keys whose every version was removed
}

// GC removes versions in [lo, hi) that no read at or above threshold
// can observe: for each key, every committed version older than the
// newest committed version at or below threshold; and that version too
// if it is a tombstone. Intents and their provisional versions are
// never touched. Callers must ensure no reader uses a timestamp below
// threshold.
func GC(rw ReadWriter, lo, hi []byte, threshold hlc.Timestamp) (GCStats, error) {
	var st GCStats
	elo, ehi := EncodeSpan(lo, hi)
	if bytes.Compare(elo, ehi) >= 0 {
		return st, nil
	}
	var garbage [][]byte
	it := rw.NewIter(elo, ehi)
	defer it.Close()
	for it.First(); it.Valid(); {
		n, isMeta, err := splitKey(it.Key())
		if err != nil {
			return st, err
		}
		mk := append([]byte(nil), it.Key()[:n]...)
		st.KeysScanned++
		var intentTS hlc.Timestamp
		kept := false
		if isMeta {
			meta, err := decodeIntentMeta(it.Value())
			if err != nil {
				return st, err
			}
			intentTS = meta.txn.WriteTimestamp
			kept = true
			it.Next()
		}
		removed, pivotSeen := 0, false
		for ; it.Valid() && bytes.HasPrefix(it.Key(), mk); it.Next() {
			vts := decodeTSDesc(it.Key()[n:])
			if (isMeta && vts == intentTS) || threshold.Less(vts) {
				kept = true
				continue
			}
			if !pivotSeen {
				pivotSeen = true
				if v := it.Value(); !(len(v) == 1 && v[0] == tagTombstone) {
					kept = true
					continue
				}
			}
			garbage = append(garbage, append([]byte(nil), it.Key()...))
			removed++
		}
		st.VersionsRemoved += removed
		if removed > 0 && !kept {
			st.KeysRemoved++
		}
		// The iterator is now at the next key (or exhausted).
	}
	for _, k := range garbage {
		rw.Delete(k)
	}
	return st, nil
}
