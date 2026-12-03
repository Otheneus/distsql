package pgwire

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/Otheneus/distsql/pkg/pgwire/pgerr"
)

// Postgres type OIDs used on the wire.
const (
	OIDUnknownUnspecified uint32 = 0 // "let the server infer" in Parse
	OIDBool               uint32 = 16
	OIDBytea              uint32 = 17
	OIDName               uint32 = 19
	OIDInt8               uint32 = 20
	OIDInt2               uint32 = 21
	OIDInt4               uint32 = 23
	OIDText               uint32 = 25
	OIDOid                uint32 = 26
	OIDFloat4             uint32 = 700
	OIDFloat8             uint32 = 701
	OIDUnknown            uint32 = 705
	OIDBpchar             uint32 = 1042 // CHAR(n)
	OIDVarchar            uint32 = 1043
	OIDDate               uint32 = 1082
	OIDTimestamp          uint32 = 1114
	OIDTimestampTZ        uint32 = 1184
	OIDInterval           uint32 = 1186
	OIDNumeric            uint32 = 1700
)

// Format codes.
const (
	FormatText   int16 = 0
	FormatBinary int16 = 1
)

// Column describes one result column (a RowDescription field).
type Column struct {
	Name    string
	TypeOID uint32
	// TypeSize is the pg_type.typlen; 0 means "derive from TypeOID"
	// (e.g. 8 for int8, -1 for variable-length types).
	TypeSize int16
	// TypeModifier is the atttypmod; 0 is sent as -1 ("none"). For
	// VARCHAR(n) Postgres uses n+4; for NUMERIC(p,s) ((p<<16)|s)+4.
	TypeModifier int32
	// TableOID / ColumnAttr identify the source column if the result column
	// is a plain table column; zero otherwise.
	TableOID   uint32
	ColumnAttr int16
}

func typeSize(oid uint32) int16 {
	switch oid {
	case OIDBool:
		return 1
	case OIDInt2:
		return 2
	case OIDInt4, OIDFloat4, OIDDate, OIDOid:
		return 4
	case OIDInt8, OIDFloat8, OIDTimestamp, OIDTimestampTZ:
		return 8
	case OIDInterval:
		return 16
	case OIDName:
		return 64
	}
	return -1
}

// ---------------------------------------------------------------------------
// Encoding result values
//
// Result rows are []any. Supported Go values per column type:
//
//	nil                        -> SQL NULL (any type)
//	bool                       -> bool
//	int, int8..int64, uint*    -> int2/int4/int8/oid/numeric/float*
//	float32, float64           -> float4/float8/numeric
//	string                     -> any type: used verbatim as the text form
//	                              (so the SQL layer may pre-encode values);
//	                              for binary format it is parsed per type
//	[]byte                     -> bytea (raw bytes), or text types
//	time.Time                  -> date / timestamp / timestamptz
//	time.Duration              -> interval
//	fmt.Stringer               -> text form via String()
//
// Binary format is supported for bool, int2/4/8, oid, float4/8, text,
// varchar, bpchar, name, unknown, bytea, date, timestamp, timestamptz,
// interval and numeric.

var pgEpoch = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

const pgEpochUnix = 946684800

// appendValue appends the wire encoding (int32 length + bytes, or -1 for
// NULL) of v for the given column type and format.
func appendValue(b []byte, v any, oid uint32, format int16) ([]byte, error) {
	if v == nil {
		return binary.BigEndian.AppendUint32(b, math.MaxUint32), nil
	}
	lenPos := len(b)
	b = append(b, 0, 0, 0, 0)
	var err error
	if format == FormatBinary {
		b, err = appendBinary(b, v, oid)
	} else {
		b, err = appendText(b, v, oid)
	}
	if err != nil {
		return b[:lenPos], err
	}
	binary.BigEndian.PutUint32(b[lenPos:], uint32(len(b)-lenPos-4))
	return b, nil
}

func encodeErr(v any, oid uint32) error {
	return pgerr.New(pgerr.DatatypeMismatch, "pgwire: cannot encode Go value of type %T as type OID %d", v, oid)
}

func appendText(b []byte, v any, oid uint32) ([]byte, error) {
	switch x := v.(type) {
	case string:
		return append(b, x...), nil
	case bool:
		if x {
			return append(b, 't'), nil
		}
		return append(b, 'f'), nil
	case int:
		return strconv.AppendInt(b, int64(x), 10), nil
	case int8:
		return strconv.AppendInt(b, int64(x), 10), nil
	case int16:
		return strconv.AppendInt(b, int64(x), 10), nil
	case int32:
		return strconv.AppendInt(b, int64(x), 10), nil
	case int64:
		return strconv.AppendInt(b, x, 10), nil
	case uint:
		return strconv.AppendUint(b, uint64(x), 10), nil
	case uint8:
		return strconv.AppendUint(b, uint64(x), 10), nil
	case uint16:
		return strconv.AppendUint(b, uint64(x), 10), nil
	case uint32:
		return strconv.AppendUint(b, uint64(x), 10), nil
	case uint64:
		return strconv.AppendUint(b, x, 10), nil
	case float32:
		return appendFloatText(b, float64(x), 32, oid), nil
	case float64:
		bits := 64
		if oid == OIDFloat4 {
			bits = 32
		}
		return appendFloatText(b, x, bits, oid), nil
	case []byte:
		if oid == OIDBytea {
			b = append(b, `\x`...)
			return hex.AppendEncode(b, x), nil
		}
		return append(b, x...), nil
	case time.Time:
		switch oid {
		case OIDDate:
			return x.AppendFormat(b, "2006-01-02"), nil
		case OIDTimestampTZ:
			return x.AppendFormat(b, "2006-01-02 15:04:05.999999Z07:00"), nil
		default:
			return x.AppendFormat(b, "2006-01-02 15:04:05.999999"), nil
		}
	case time.Duration:
		return appendIntervalText(b, x), nil
	case fmt.Stringer:
		return append(b, x.String()...), nil
	}
	return b, encodeErr(v, oid)
}

func appendFloatText(b []byte, f float64, bits int, oid uint32) []byte {
	switch {
	case math.IsNaN(f):
		return append(b, "NaN"...)
	case math.IsInf(f, 1):
		return append(b, "Infinity"...)
	case math.IsInf(f, -1):
		return append(b, "-Infinity"...)
	}
	if oid == OIDNumeric {
		return strconv.AppendFloat(b, f, 'f', -1, bits)
	}
	return strconv.AppendFloat(b, f, 'g', -1, bits)
}

func appendIntervalText(b []byte, d time.Duration) []byte {
	if d < 0 {
		b = append(b, '-')
		d = -d
	}
	h := int64(d / time.Hour)
	m := int64(d/time.Minute) % 60
	s := int64(d/time.Second) % 60
	us := int64(d/time.Microsecond) % 1e6
	b = fmt.Appendf(b, "%02d:%02d:%02d", h, m, s)
	if us != 0 {
		b = fmt.Appendf(b, ".%06d", us)
	}
	return b
}

func toInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int:
		return int64(x), true
	case int8:
		return int64(x), true
	case int16:
		return int64(x), true
	case int32:
		return int64(x), true
	case int64:
		return x, true
	case uint:
		return int64(x), x <= math.MaxInt64
	case uint8:
		return int64(x), true
	case uint16:
		return int64(x), true
	case uint32:
		return int64(x), true
	case uint64:
		return int64(x), x <= math.MaxInt64
	case string:
		n, err := strconv.ParseInt(x, 10, 64)
		return n, err == nil
	}
	return 0, false
}

func toFloat64(v any) (float64, bool) {
	switch x := v.(type) {
	case float32:
		return float64(x), true
	case float64:
		return x, true
	case string:
		f, err := strconv.ParseFloat(x, 64)
		return f, err == nil
	}
	if n, ok := toInt64(v); ok {
		return float64(n), true
	}
	return 0, false
}

func appendBinary(b []byte, v any, oid uint32) ([]byte, error) {
	switch oid {
	case OIDBool:
		switch x := v.(type) {
		case bool:
			if x {
				return append(b, 1), nil
			}
			return append(b, 0), nil
		case string:
			bv, err := parseBool(x)
			if err != nil {
				return b, err
			}
			return appendBinary(b, bv, oid)
		}
	case OIDInt2, OIDInt4, OIDInt8, OIDOid:
		n, ok := toInt64(v)
		if !ok {
			break
		}
		switch oid {
		case OIDInt2:
			if n < math.MinInt16 || n > math.MaxInt16 {
				return b, pgerr.New(pgerr.NumericValueOutOfRange, "smallint out of range")
			}
			return binary.BigEndian.AppendUint16(b, uint16(n)), nil
		case OIDInt4:
			if n < math.MinInt32 || n > math.MaxInt32 {
				return b, pgerr.New(pgerr.NumericValueOutOfRange, "integer out of range")
			}
			return binary.BigEndian.AppendUint32(b, uint32(n)), nil
		case OIDOid:
			return binary.BigEndian.AppendUint32(b, uint32(n)), nil
		default:
			return binary.BigEndian.AppendUint64(b, uint64(n)), nil
		}
	case OIDFloat4:
		if f, ok := toFloat64(v); ok {
			return binary.BigEndian.AppendUint32(b, math.Float32bits(float32(f))), nil
		}
	case OIDFloat8:
		if f, ok := toFloat64(v); ok {
			return binary.BigEndian.AppendUint64(b, math.Float64bits(f)), nil
		}
	case OIDText, OIDVarchar, OIDBpchar, OIDName, OIDUnknown, OIDUnknownUnspecified:
		return appendText(b, v, oid)
	case OIDBytea:
		switch x := v.(type) {
		case []byte:
			return append(b, x...), nil
		case string:
			return append(b, x...), nil
		}
	case OIDDate, OIDTimestamp, OIDTimestampTZ:
		var t time.Time
		switch x := v.(type) {
		case time.Time:
			t = x
		case string:
			var err error
			if t, err = parseTime(x, oid); err != nil {
				return b, err
			}
		default:
			return b, encodeErr(v, oid)
		}
		if oid == OIDDate {
			return binary.BigEndian.AppendUint32(b, uint32(int32(dateDays(t)))), nil
		}
		if oid == OIDTimestamp {
			// Use the wall-clock fields regardless of location.
			t = time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
		}
		us := (t.Unix()-pgEpochUnix)*1e6 + int64(t.Nanosecond()/1000)
		return binary.BigEndian.AppendUint64(b, uint64(us)), nil
	case OIDInterval:
		if d, ok := v.(time.Duration); ok {
			b = binary.BigEndian.AppendUint64(b, uint64(d.Microseconds()))
			b = binary.BigEndian.AppendUint32(b, 0) // days
			return binary.BigEndian.AppendUint32(b, 0), nil
		}
	case OIDNumeric:
		var s string
		switch x := v.(type) {
		case string:
			s = x
		case float32:
			s = string(appendFloatText(nil, float64(x), 32, OIDNumeric))
		case float64:
			s = string(appendFloatText(nil, x, 64, OIDNumeric))
		default:
			n, ok := toInt64(v)
			if !ok {
				return b, encodeErr(v, oid)
			}
			s = strconv.FormatInt(n, 10)
		}
		return appendNumericBinary(b, s)
	default:
		return b, pgerr.New(pgerr.FeatureNotSupported, "binary format is not supported for type OID %d", oid)
	}
	return b, encodeErr(v, oid)
}

func dateDays(t time.Time) int64 {
	d := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
	secs := d.Unix() - pgEpochUnix
	return secs / 86400 // exact: d is midnight UTC
}

// appendNumericBinary encodes a decimal string in Postgres NUMERIC binary
// format (base-10000 digits).
func appendNumericBinary(b []byte, s string) ([]byte, error) {
	const (
		signPos  = 0x0000
		signNeg  = 0x4000
		signNaN  = 0xC000
		signPInf = 0xD000
		signNInf = 0xF000
	)
	header := func(ndigits, weight int, sign uint16, dscale int) {
		b = binary.BigEndian.AppendUint16(b, uint16(ndigits))
		b = binary.BigEndian.AppendUint16(b, uint16(int16(weight)))
		b = binary.BigEndian.AppendUint16(b, sign)
		b = binary.BigEndian.AppendUint16(b, uint16(dscale))
	}
	s = strings.TrimSpace(s)
	switch strings.ToLower(s) {
	case "nan":
		header(0, 0, signNaN, 0)
		return b, nil
	case "infinity", "+infinity", "inf":
		header(0, 0, signPInf, 0)
		return b, nil
	case "-infinity", "-inf":
		header(0, 0, signNInf, 0)
		return b, nil
	}
	if strings.ContainsAny(s, "eE") {
		f, _, err := big.ParseFloat(s, 10, 256, big.ToNearestEven)
		if err != nil {
			return b, pgerr.New(pgerr.InvalidTextRepresentation, "invalid input syntax for type numeric: %q", s)
		}
		s = f.Text('f', -1)
	}
	sign := uint16(signPos)
	if strings.HasPrefix(s, "-") {
		sign = signNeg
		s = s[1:]
	} else {
		s = strings.TrimPrefix(s, "+")
	}
	ip, fp, _ := strings.Cut(s, ".")
	for _, part := range []string{ip, fp} {
		for _, c := range part {
			if c < '0' || c > '9' {
				return b, pgerr.New(pgerr.InvalidTextRepresentation, "invalid input syntax for type numeric: %q", s)
			}
		}
	}
	if ip == "" && fp == "" {
		return b, pgerr.New(pgerr.InvalidTextRepresentation, "invalid input syntax for type numeric: %q", s)
	}
	dscale := len(fp)
	ip = strings.TrimLeft(ip, "0")
	if pad := (4 - len(ip)%4) % 4; pad > 0 {
		ip = strings.Repeat("0", pad) + ip
	}
	if pad := (4 - len(fp)%4) % 4; pad > 0 {
		fp += strings.Repeat("0", pad)
	}
	all := ip + fp
	digits := make([]uint16, 0, len(all)/4)
	for i := 0; i < len(all); i += 4 {
		d, _ := strconv.Atoi(all[i : i+4])
		digits = append(digits, uint16(d))
	}
	weight := len(ip)/4 - 1
	for len(digits) > 0 && digits[0] == 0 {
		digits = digits[1:]
		weight--
	}
	for len(digits) > 0 && digits[len(digits)-1] == 0 {
		digits = digits[:len(digits)-1]
	}
	if len(digits) == 0 {
		weight, sign = 0, signPos
	}
	header(len(digits), weight, sign, dscale)
	for _, d := range digits {
		b = binary.BigEndian.AppendUint16(b, d)
	}
	return b, nil
}

func decodeNumericBinary(data []byte) (string, error) {
	bad := pgerr.New(pgerr.InvalidBinaryRepresentation, "invalid binary numeric")
	if len(data) < 8 {
		return "", bad
	}
	ndigits := int(binary.BigEndian.Uint16(data))
	weight := int(int16(binary.BigEndian.Uint16(data[2:])))
	sign := binary.BigEndian.Uint16(data[4:])
	dscale := int(binary.BigEndian.Uint16(data[6:]))
	if len(data) != 8+2*ndigits {
		return "", bad
	}
	switch sign {
	case 0xC000:
		return "NaN", nil
	case 0xD000:
		return "Infinity", nil
	case 0xF000:
		return "-Infinity", nil
	}
	digit := func(i int) int {
		if i < 0 || i >= ndigits {
			return 0
		}
		return int(binary.BigEndian.Uint16(data[8+2*i:]))
	}
	var sb strings.Builder
	if sign == 0x4000 {
		sb.WriteByte('-')
	}
	if weight < 0 {
		sb.WriteByte('0')
	} else {
		for i := 0; i <= weight; i++ {
			if i == 0 {
				sb.WriteString(strconv.Itoa(digit(i)))
			} else {
				fmt.Fprintf(&sb, "%04d", digit(i))
			}
		}
	}
	if dscale > 0 {
		var frac strings.Builder
		for i := weight + 1; frac.Len() < dscale; i++ {
			fmt.Fprintf(&frac, "%04d", digit(i))
		}
		sb.WriteByte('.')
		sb.WriteString(frac.String()[:dscale])
	}
	return sb.String(), nil
}

// ---------------------------------------------------------------------------
// Decoding parameters
//
// Bind parameters are decoded according to the statement's parameter OIDs
// (after inference; 0 is treated as text) into:
//
//	int2/int4/int8/oid       -> int64
//	float4/float8            -> float64
//	bool                     -> bool
//	numeric                  -> string (decimal text, e.g. "-12.50")
//	text/varchar/bpchar/name/unknown/unspecified -> string
//	bytea                    -> []byte
//	date/timestamp/timestamptz -> time.Time (UTC; for timestamptz the instant)
//	interval                 -> time.Duration (binary only when days/months are 0; text -> string)
//	NULL                     -> nil

func decodeParam(data []byte, oid uint32, format int16) (any, error) {
	if data == nil {
		return nil, nil
	}
	if format == FormatBinary {
		return decodeBinary(data, oid)
	}
	if format != FormatText {
		return nil, pgerr.New(pgerr.ProtocolViolation, "unsupported format code: %d", format)
	}
	s := string(data)
	invalid := func(typ string) error {
		return pgerr.New(pgerr.InvalidTextRepresentation, "invalid input syntax for type %s: %q", typ, s)
	}
	switch oid {
	case OIDInt2, OIDInt4, OIDInt8, OIDOid:
		bits := map[uint32]int{OIDInt2: 16, OIDInt4: 32, OIDInt8: 64, OIDOid: 64}[oid]
		n, err := strconv.ParseInt(strings.TrimSpace(s), 10, bits)
		if err != nil {
			if ne, ok := err.(*strconv.NumError); ok && ne.Err == strconv.ErrRange {
				return nil, pgerr.New(pgerr.NumericValueOutOfRange, "value %q is out of range for type", s)
			}
			return nil, invalid("integer")
		}
		return n, nil
	case OIDFloat4, OIDFloat8:
		f, err := parseFloat(s)
		if err != nil {
			return nil, invalid("double precision")
		}
		return f, nil
	case OIDNumeric:
		t := strings.TrimSpace(s)
		if _, err := parseFloat(t); err != nil {
			return nil, invalid("numeric")
		}
		return t, nil
	case OIDBool:
		return parseBool(s)
	case OIDBytea:
		if strings.HasPrefix(s, `\x`) {
			bs, err := hex.DecodeString(s[2:])
			if err != nil {
				return nil, invalid("bytea")
			}
			return bs, nil
		}
		return []byte(s), nil
	case OIDDate, OIDTimestamp, OIDTimestampTZ:
		return parseTime(s, oid)
	}
	return s, nil
}

func parseFloat(s string) (float64, error) {
	s = strings.TrimSpace(s)
	switch strings.ToLower(s) {
	case "nan":
		return math.NaN(), nil
	case "infinity", "+infinity", "inf":
		return math.Inf(1), nil
	case "-infinity", "-inf":
		return math.Inf(-1), nil
	}
	return strconv.ParseFloat(s, 64)
}

func parseBool(s string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "t", "true", "y", "yes", "on", "1":
		return true, nil
	case "f", "false", "n", "no", "off", "0":
		return false, nil
	}
	return false, pgerr.New(pgerr.InvalidTextRepresentation, "invalid input syntax for type boolean: %q", s)
}

var (
	tsLayouts   = []string{"2006-01-02 15:04:05.999999999", "2006-01-02T15:04:05.999999999", "2006-01-02"}
	tstzLayouts = []string{"2006-01-02 15:04:05.999999999Z07:00:00", "2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05.999999999Z07", "2006-01-02T15:04:05.999999999Z07:00", time.RFC3339Nano}
)

func parseTime(s string, oid uint32) (time.Time, error) {
	s = strings.TrimSpace(s)
	layouts := tsLayouts
	if oid == OIDTimestampTZ {
		layouts = append(tstzLayouts, tsLayouts...)
	}
	for _, l := range layouts {
		if t, err := time.Parse(l, s); err == nil {
			if oid == OIDDate {
				t = time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
			}
			return t.UTC(), nil
		}
	}
	return time.Time{}, pgerr.New(pgerr.InvalidDatetimeFormat, "invalid input syntax for type timestamp: %q", s)
}

func decodeBinary(data []byte, oid uint32) (any, error) {
	wantLen := func(n int) error {
		if len(data) != n {
			return pgerr.New(pgerr.InvalidBinaryRepresentation,
				"incorrect binary data format: expected %d bytes for type OID %d, got %d", n, oid, len(data))
		}
		return nil
	}
	switch oid {
	case OIDBool:
		if err := wantLen(1); err != nil {
			return nil, err
		}
		return data[0] != 0, nil
	case OIDInt2:
		if err := wantLen(2); err != nil {
			return nil, err
		}
		return int64(int16(binary.BigEndian.Uint16(data))), nil
	case OIDInt4:
		if err := wantLen(4); err != nil {
			return nil, err
		}
		return int64(int32(binary.BigEndian.Uint32(data))), nil
	case OIDOid:
		if err := wantLen(4); err != nil {
			return nil, err
		}
		return int64(binary.BigEndian.Uint32(data)), nil
	case OIDInt8:
		if err := wantLen(8); err != nil {
			return nil, err
		}
		return int64(binary.BigEndian.Uint64(data)), nil
	case OIDFloat4:
		if err := wantLen(4); err != nil {
			return nil, err
		}
		return float64(math.Float32frombits(binary.BigEndian.Uint32(data))), nil
	case OIDFloat8:
		if err := wantLen(8); err != nil {
			return nil, err
		}
		return math.Float64frombits(binary.BigEndian.Uint64(data)), nil
	case OIDText, OIDVarchar, OIDBpchar, OIDName, OIDUnknown, OIDUnknownUnspecified:
		return string(data), nil
	case OIDBytea:
		return append([]byte(nil), data...), nil
	case OIDDate:
		if err := wantLen(4); err != nil {
			return nil, err
		}
		days := int64(int32(binary.BigEndian.Uint32(data)))
		return time.Unix(pgEpochUnix+days*86400, 0).UTC(), nil
	case OIDTimestamp, OIDTimestampTZ:
		if err := wantLen(8); err != nil {
			return nil, err
		}
		us := int64(binary.BigEndian.Uint64(data))
		return time.Unix(pgEpochUnix+us/1e6, (us%1e6)*1000).UTC(), nil
	case OIDInterval:
		if err := wantLen(16); err != nil {
			return nil, err
		}
		us := int64(binary.BigEndian.Uint64(data))
		days := int32(binary.BigEndian.Uint32(data[8:]))
		months := int32(binary.BigEndian.Uint32(data[12:]))
		if months != 0 {
			return nil, pgerr.New(pgerr.FeatureNotSupported, "interval parameters with months are not supported")
		}
		return time.Duration(us)*time.Microsecond + time.Duration(days)*24*time.Hour, nil
	case OIDNumeric:
		return decodeNumericBinary(data)
	}
	return nil, pgerr.New(pgerr.FeatureNotSupported, "binary format is not supported for parameter type OID %d", oid)
}
