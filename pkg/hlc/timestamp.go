// Package hlc implements a hybrid logical clock: timestamps that combine
// a physical wall time (nanoseconds) with a logical counter so that
// causally related events are always ordered even when physical clocks
// are skewed (within a configured maximum offset).
package hlc

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"time"
)

// Timestamp is an HLC timestamp. The zero value is "no timestamp" and
// sorts before every other non-negative timestamp.
type Timestamp struct {
	WallTime int64 // nanoseconds since the Unix epoch
	Logical  int32
}

var (
	// MinTimestamp is the smallest non-zero timestamp.
	MinTimestamp = Timestamp{WallTime: 0, Logical: 1}
	// MaxTimestamp is the largest representable timestamp.
	MaxTimestamp = Timestamp{WallTime: math.MaxInt64, Logical: math.MaxInt32}
)

// EncodedLen is the size of the fixed-width encoding.
const EncodedLen = 12

func (t Timestamp) IsZero() bool { return t.WallTime == 0 && t.Logical == 0 }

// Compare returns -1, 0, +1.
func (t Timestamp) Compare(o Timestamp) int {
	switch {
	case t.WallTime < o.WallTime:
		return -1
	case t.WallTime > o.WallTime:
		return 1
	case t.Logical < o.Logical:
		return -1
	case t.Logical > o.Logical:
		return 1
	}
	return 0
}

func (t Timestamp) Less(o Timestamp) bool {
	return t.WallTime < o.WallTime || (t.WallTime == o.WallTime && t.Logical < o.Logical)
}
func (t Timestamp) LessEq(o Timestamp) bool { return !o.Less(t) }
func (t Timestamp) Equal(o Timestamp) bool  { return t == o }

// Next returns the smallest timestamp greater than t.
func (t Timestamp) Next() Timestamp {
	if t.Logical == math.MaxInt32 {
		if t.WallTime == math.MaxInt64 {
			return t // saturate
		}
		return Timestamp{WallTime: t.WallTime + 1}
	}
	return Timestamp{WallTime: t.WallTime, Logical: t.Logical + 1}
}

// Prev returns the largest timestamp smaller than t. Prev of the zero
// timestamp is the zero timestamp (saturates).
func (t Timestamp) Prev() Timestamp {
	if t.Logical > 0 {
		return Timestamp{WallTime: t.WallTime, Logical: t.Logical - 1}
	}
	if t.WallTime > 0 {
		return Timestamp{WallTime: t.WallTime - 1, Logical: math.MaxInt32}
	}
	return Timestamp{}
}

// Forward returns the later of t and o.
func (t Timestamp) Forward(o Timestamp) Timestamp {
	if t.Less(o) {
		return o
	}
	return t
}

// Backward returns the earlier of t and o.
func (t Timestamp) Backward(o Timestamp) Timestamp {
	if o.Less(t) {
		return o
	}
	return t
}

// Add returns t advanced by d of wall time, with the logical part reset.
func (t Timestamp) Add(d time.Duration) Timestamp {
	return Timestamp{WallTime: t.WallTime + int64(d)}
}

// GoTime converts the wall part to a time.Time.
func (t Timestamp) GoTime() time.Time { return time.Unix(0, t.WallTime) }

func (t Timestamp) String() string {
	return fmt.Sprintf("%d.%09d,%d", t.WallTime/1e9, t.WallTime%1e9, t.Logical)
}

// AppendEncoded appends a fixed 12-byte big-endian encoding whose
// bytewise order equals timestamp order (including negative values).
func (t Timestamp) AppendEncoded(b []byte) []byte {
	b = binary.BigEndian.AppendUint64(b, uint64(t.WallTime)^(1<<63))
	return binary.BigEndian.AppendUint32(b, uint32(t.Logical)^(1<<31))
}

// Encode returns the 12-byte order-preserving encoding.
func (t Timestamp) Encode() []byte { return t.AppendEncoded(make([]byte, 0, EncodedLen)) }

// ErrBadEncoding is returned for malformed timestamp encodings.
var ErrBadEncoding = errors.New("hlc: bad timestamp encoding")

// Decode parses an encoding produced by Encode.
func Decode(b []byte) (Timestamp, error) {
	if len(b) != EncodedLen {
		return Timestamp{}, ErrBadEncoding
	}
	return Timestamp{
		WallTime: int64(binary.BigEndian.Uint64(b) ^ (1 << 63)),
		Logical:  int32(binary.BigEndian.Uint32(b[8:]) ^ (1 << 31)),
	}, nil
}
