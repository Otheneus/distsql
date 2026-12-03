package catalog

import (
	"bytes"
	"context"
	"encoding/json"
	"sort"

	"github.com/Otheneus/distsql/pkg/kv/kvapi"
	"github.com/Otheneus/distsql/pkg/sql/types"
)

// ColStats are per-column statistics. Bounds are the key encodings
// (ascending) of the boundaries of an equi-depth histogram over the non-NULL
// values: Bounds[0] is the minimum, Bounds[len-1] the maximum, and each of
// the len-1 buckets holds the same number of rows.
type ColStats struct {
	Distinct  float64
	NullCount float64
	Bounds    [][]byte `json:",omitempty"`
}

type TableStats struct {
	RowCount float64
	Cols     map[uint32]*ColStats
}

func GetStats(ctx context.Context, txn kvapi.Txn, id uint64) (*TableStats, error) {
	v, ok, err := txn.Get(ctx, statsKey(id))
	if err != nil || !ok {
		return nil, err
	}
	s := &TableStats{}
	if err := json.Unmarshal(v, s); err != nil {
		return nil, err
	}
	return s, nil
}

func PutStats(ctx context.Context, txn kvapi.Txn, id uint64, s *TableStats) error {
	v, err := json.Marshal(s)
	if err != nil {
		return err
	}
	return txn.Put(ctx, statsKey(id), v)
}

// BuildHistogram computes equi-depth bucket boundaries from sample values.
func BuildHistogram(vals []types.Datum, buckets int) [][]byte {
	if len(vals) == 0 {
		return nil
	}
	enc := make([][]byte, len(vals))
	for i, v := range vals {
		enc[i] = EncodeDatumKey(nil, v, false)
	}
	sort.Slice(enc, func(i, j int) bool { return bytes.Compare(enc[i], enc[j]) < 0 })
	if buckets > len(enc) {
		buckets = len(enc)
	}
	out := make([][]byte, 0, buckets+1)
	for i := 0; i <= buckets; i++ {
		p := i * (len(enc) - 1) / buckets
		out = append(out, enc[p])
	}
	return out
}

// FracLE estimates the fraction of non-NULL values <= d (or < d when
// !inclusive) from the histogram; ok is false without a histogram.
func (c *ColStats) FracLE(d types.Datum, inclusive bool) (float64, bool) {
	n := len(c.Bounds)
	if n < 2 {
		return 0, false
	}
	k := EncodeDatumKey(nil, d, false)
	// number of bounds < k (or <= k)
	i := sort.Search(n, func(i int) bool {
		cmp := bytes.Compare(c.Bounds[i], k)
		if inclusive {
			return cmp > 0
		}
		return cmp >= 0
	})
	switch {
	case i == 0:
		return 0, true
	case i >= n:
		return 1, true
	}
	// k lies inside bucket i-1 (between Bounds[i-1] and Bounds[i]).
	f := (float64(i-1) + 0.5) / float64(n-1)
	return f, true
}
