// Package encoding has order-preserving key encodings for SQL values.
// bytes.Compare on encoded keys matches SQL ordering of the values.
// Each value starts with a tag byte; NULL sorts first (ascending).
// Descending variants invert every byte of the ascending form.
package encoding

import (
	"encoding/binary"
	"errors"
	"math"
)

const (
	tagNull    = 0x00
	tagNotNull = 0x01 // for nullable desc encodings
	tagInt     = 0x10
	tagFloat   = 0x20
	tagBytes   = 0x30
	tagFalse   = 0x40
	tagTrue    = 0x41

	escape    = 0x00
	escaped00 = 0xff
	term      = 0x01
)

var ErrCorrupt = errors.New("encoding: corrupt key")

// Dir is the sort direction of a key column.
type Dir bool

const (
	Asc  Dir = false
	Desc Dir = true
)

func EncodeNull(b []byte, d Dir) []byte {
	if d == Desc {
		return append(b, 0xff) // NULL sorts last in a DESC column
	}
	return append(b, tagNull)
}

// EncodeInt: tag + big-endian with sign bit flipped.
func EncodeInt(b []byte, v int64, d Dir) []byte {
	start := len(b)
	b = append(b, tagInt)
	b = binary.BigEndian.AppendUint64(b, uint64(v)^(1<<63))
	return maybeInvert(b, start, d)
}

// EncodeFloat: IEEE bits, flip sign bit for positives, all bits for negatives.
// NaN sorts before all numbers.
func EncodeFloat(b []byte, f float64, d Dir) []byte {
	start := len(b)
	b = append(b, tagFloat)
	var u uint64
	if math.IsNaN(f) {
		u = 0
	} else {
		u = math.Float64bits(f)
		if f == 0 {
			u = 0 // -0 == +0
		}
		if u&(1<<63) != 0 {
			u = ^u
		} else {
			u |= 1 << 63
		}
	}
	b = binary.BigEndian.AppendUint64(b, u)
	return maybeInvert(b, start, d)
}

// EncodeBytes: tag + bytes with 0x00 escaped to 0x00 0xff, then 0x00 0x01.
func EncodeBytes(b []byte, v []byte, d Dir) []byte {
	start := len(b)
	b = append(b, tagBytes)
	for _, c := range v {
		if c == escape {
			b = append(b, escape, escaped00)
		} else {
			b = append(b, c)
		}
	}
	b = append(b, escape, term)
	return maybeInvert(b, start, d)
}

func EncodeString(b []byte, s string, d Dir) []byte { return EncodeBytes(b, []byte(s), d) }

func EncodeBool(b []byte, v bool, d Dir) []byte {
	start := len(b)
	if v {
		b = append(b, tagTrue)
	} else {
		b = append(b, tagFalse)
	}
	return maybeInvert(b, start, d)
}

// EncodeUvarint is a compact order-preserving uint (for table/index IDs):
// one length byte then big-endian minimal bytes.
func EncodeUvarint(b []byte, v uint64) []byte {
	n := 0
	for x := v; x > 0; x >>= 8 {
		n++
	}
	b = append(b, byte(n))
	for i := n - 1; i >= 0; i-- {
		b = append(b, byte(v>>(8*i)))
	}
	return b
}

func DecodeUvarint(b []byte) ([]byte, uint64, error) {
	if len(b) == 0 || int(b[0]) > 8 || len(b) < 1+int(b[0]) {
		return nil, 0, ErrCorrupt
	}
	n := int(b[0])
	var v uint64
	for i := 0; i < n; i++ {
		v = v<<8 | uint64(b[1+i])
	}
	return b[1+n:], v, nil
}

func maybeInvert(b []byte, start int, d Dir) []byte {
	if d == Desc {
		for i := start; i < len(b); i++ {
			b[i] = ^b[i]
		}
	}
	return b
}

// Kind of the next encoded value.
type Kind int

const (
	KindUnknown Kind = iota
	KindNull
	KindInt
	KindFloat
	KindBytes
	KindBool
)

// PeekKind returns the kind of the next value in b.
func PeekKind(b []byte, d Dir) Kind {
	if len(b) == 0 {
		return KindUnknown
	}
	t := b[0]
	if d == Desc {
		if t == 0xff {
			return KindNull
		}
		t = ^t
	} else if t == tagNull {
		return KindNull
	}
	switch t {
	case tagInt:
		return KindInt
	case tagFloat:
		return KindFloat
	case tagBytes:
		return KindBytes
	case tagFalse, tagTrue:
		return KindBool
	}
	return KindUnknown
}

func DecodeNull(b []byte, d Dir) ([]byte, bool) {
	if PeekKind(b, d) == KindNull {
		return b[1:], true
	}
	return b, false
}

func inv(c byte, d Dir) byte {
	if d == Desc {
		return ^c
	}
	return c
}

func DecodeInt(b []byte, d Dir) ([]byte, int64, error) {
	if len(b) < 9 || inv(b[0], d) != tagInt {
		return nil, 0, ErrCorrupt
	}
	u := binary.BigEndian.Uint64(b[1:9])
	if d == Desc {
		u = ^u
	}
	return b[9:], int64(u ^ (1 << 63)), nil
}

func DecodeFloat(b []byte, d Dir) ([]byte, float64, error) {
	if len(b) < 9 || inv(b[0], d) != tagFloat {
		return nil, 0, ErrCorrupt
	}
	u := binary.BigEndian.Uint64(b[1:9])
	if d == Desc {
		u = ^u
	}
	switch {
	case u == 0:
		return b[9:], math.NaN(), nil
	case u&(1<<63) != 0:
		u &^= 1 << 63
	default:
		u = ^u
	}
	return b[9:], math.Float64frombits(u), nil
}

func DecodeBytes(b []byte, d Dir) ([]byte, []byte, error) {
	if len(b) < 1 || inv(b[0], d) != tagBytes {
		return nil, nil, ErrCorrupt
	}
	var out []byte
	for i := 1; i < len(b); i++ {
		c := inv(b[i], d)
		if c != escape {
			out = append(out, c)
			continue
		}
		if i+1 >= len(b) {
			return nil, nil, ErrCorrupt
		}
		switch inv(b[i+1], d) {
		case term:
			return b[i+2:], out, nil
		case escaped00:
			out = append(out, 0)
			i++
		default:
			return nil, nil, ErrCorrupt
		}
	}
	return nil, nil, ErrCorrupt
}

func DecodeBool(b []byte, d Dir) ([]byte, bool, error) {
	if len(b) < 1 {
		return nil, false, ErrCorrupt
	}
	switch inv(b[0], d) {
	case tagTrue:
		return b[1:], true, nil
	case tagFalse:
		return b[1:], false, nil
	}
	return nil, false, ErrCorrupt
}

// PrefixEnd returns the smallest key greater than every key with prefix p
// (nil if none, i.e. p is all 0xff).
func PrefixEnd(p []byte) []byte {
	e := append([]byte(nil), p...)
	for i := len(e) - 1; i >= 0; i-- {
		e[i]++
		if e[i] != 0 {
			return e[:i+1]
		}
	}
	return nil
}
