package pgwire

import (
	"encoding/binary"
	"math"
	"testing"
	"time"
)

func TestNumericBinaryRoundTrip(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"0", "0"}, {"1", "1"}, {"-1", "-1"}, {"12345.6789", "12345.6789"}, {"-0.001", "-0.001"},
		{"10000", "10000"}, {"100000000.5", "100000000.5"}, {"0.00001234", "0.00001234"},
		{"1.50", "1.50"}, {"007", "7"}, {"1e3", "1000"}, {"NaN", "NaN"}, {"-Infinity", "-Infinity"},
		{"99999999999999999999.99999999", "99999999999999999999.99999999"}, {".5", "0.5"},
	} {
		b, err := appendNumericBinary(nil, tc.in)
		if err != nil {
			t.Fatalf("%s: %v", tc.in, err)
		}
		got, err := decodeNumericBinary(b)
		if err != nil || got != tc.want {
			t.Errorf("%s: got %q %v, want %q", tc.in, got, err, tc.want)
		}
	}
	// Known encoding from Postgres: 12345.678 -> ndigits 3, weight 1, dscale 3, digits 1 2345 6780.
	b, _ := appendNumericBinary(nil, "12345.678")
	want := []uint16{3, 1, 0, 3, 1, 2345, 6780}
	for i, w := range want {
		if g := binary.BigEndian.Uint16(b[2*i:]); g != w {
			t.Errorf("word %d = %d, want %d", i, g, w)
		}
	}
	if _, err := appendNumericBinary(nil, "12a"); err == nil {
		t.Error("expected error")
	}
}

func TestEncodeDecode(t *testing.T) {
	ts := time.Date(2024, 2, 29, 13, 14, 15, 123456000, time.UTC)
	cases := []struct {
		v   any
		oid uint32
		txt string
	}{
		{true, OIDBool, "t"},
		{int64(-42), OIDInt8, "-42"},
		{int32(7), OIDInt4, "7"},
		{int16(3), OIDInt2, "3"},
		{1.5, OIDFloat8, "1.5"},
		{float32(0.1), OIDFloat4, "0.1"},
		{math.Inf(-1), OIDFloat8, "-Infinity"},
		{"héllo", OIDText, "héllo"},
		{[]byte{0xde, 0xad}, OIDBytea, `\xdead`},
		{ts, OIDTimestamp, "2024-02-29 13:14:15.123456"},
		{ts, OIDTimestampTZ, "2024-02-29 13:14:15.123456Z"},
		{ts, OIDDate, "2024-02-29"},
		{"3.14", OIDNumeric, "3.14"},
		{90*time.Minute + time.Microsecond, OIDInterval, "01:30:00.000001"},
	}
	for _, c := range cases {
		b, err := appendValue(nil, c.v, c.oid, FormatText)
		if err != nil {
			t.Fatalf("%v: %v", c.v, err)
		}
		if got := string(b[4:]); got != c.txt {
			t.Errorf("text %v/%d = %q, want %q", c.v, c.oid, got, c.txt)
		}
		bb, err := appendValue(nil, c.v, c.oid, FormatBinary)
		if err != nil {
			t.Fatalf("binary %v: %v", c.v, err)
		}
		if int(binary.BigEndian.Uint32(bb)) != len(bb)-4 {
			t.Errorf("length prefix wrong for %v", c.v)
		}
		if c.oid == OIDInterval {
			continue
		}
		dec, err := decodeParam(bb[4:], c.oid, FormatBinary)
		if err != nil {
			t.Fatalf("decode %v: %v", c.v, err)
		}
		dtxt, err := appendValue(nil, dec, c.oid, FormatText)
		if err != nil || string(dtxt[4:]) != c.txt {
			t.Errorf("binary round trip %v/%d: got %v (%q)", c.v, c.oid, dec, dtxt)
		}
		// Text decode then re-encode is also stable.
		tdec, err := decodeParam([]byte(c.txt), c.oid, FormatText)
		if err != nil {
			t.Fatalf("text decode %q: %v", c.txt, err)
		}
		if t2, _ := appendValue(nil, tdec, c.oid, FormatText); string(t2[4:]) != c.txt {
			t.Errorf("text round trip %q -> %v -> %q", c.txt, tdec, t2[4:])
		}
	}
	if b, _ := appendValue(nil, nil, OIDInt8, FormatBinary); int32(binary.BigEndian.Uint32(b)) != -1 {
		t.Error("NULL encoding")
	}
	if _, err := appendValue(nil, int64(1<<40), OIDInt4, FormatBinary); err == nil {
		t.Error("expected int4 overflow")
	}
	if _, err := decodeParam([]byte{1, 2}, OIDInt8, FormatBinary); err == nil {
		t.Error("expected bad length")
	}
	if _, err := decodeParam([]byte("99999"), OIDInt2, FormatText); err == nil {
		t.Error("expected int2 range error")
	}
	if v, _ := decodeParam(nil, OIDText, FormatText); v != nil {
		t.Error("NULL param")
	}
}
