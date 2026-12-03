// Package types defines SQL types and datums for distsql.
//
// A Datum is a Go value: nil (SQL NULL), int64, float64, string or bool.
// Which one is used is determined by the type's Family:
//
//	Int (INT2/INT4/INT8), Date (days since 1970-01-01),
//	Timestamp (microseconds since the Unix epoch, UTC)      -> int64
//	Float, Decimal                                          -> float64
//	String, Bytes                                           -> string
//	Bool                                                    -> bool
//
// DECIMAL is stored as a float64 that is rounded to the declared scale when
// written to a column and formatted with that scale on output. It is not an
// arbitrary-precision decimal (documented limitation).
package types

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/Otheneus/distsql/pkg/pgwire/pgerr"
	"github.com/Otheneus/distsql/pkg/sql/ast"
)

// Datum is a SQL value; see the package doc.
type Datum = any

type Family uint8

const (
	Unknown Family = iota // type of an untyped NULL / string literal
	Bool
	Int
	Float
	Decimal
	String
	Bytes
	Date
	Timestamp
)

// T is a SQL type. It is comparable.
type T struct {
	Family Family
	// Width: Int: 16/32/64 bits; String: max length (0 = unlimited);
	// Decimal: precision (0 = unspecified).
	Width int
	Scale int  // Decimal scale, valid if Width > 0
	TZ    bool // TIMESTAMPTZ
}

var (
	TUnknown   = T{}
	TBool      = T{Family: Bool}
	TInt2      = T{Family: Int, Width: 16}
	TInt4      = T{Family: Int, Width: 32}
	TInt8      = T{Family: Int, Width: 64}
	TFloat     = T{Family: Float}
	TDecimal   = T{Family: Decimal}
	TString    = T{Family: String}
	TBytes     = T{Family: Bytes}
	TDate      = T{Family: Date}
	TTimestamp = T{Family: Timestamp}
)

// Phys is the physical representation class of a type.
type Phys uint8

const (
	PhysNone Phys = iota
	PhysI64
	PhysF64
	PhysStr
	PhysBool
)

func (t T) Phys() Phys {
	switch t.Family {
	case Int, Date, Timestamp:
		return PhysI64
	case Float, Decimal:
		return PhysF64
	case String, Bytes:
		return PhysStr
	case Bool:
		return PhysBool
	}
	return PhysNone
}

func (t T) IsNumeric() bool { return t.Family == Int || t.Family == Float || t.Family == Decimal }

// Equivalent reports whether two types have the same family (values are
// interchangeable without a cast).
func (t T) Equivalent(o T) bool { return t.Family == o.Family }

func (t T) String() string {
	switch t.Family {
	case Bool:
		return "BOOL"
	case Int:
		switch t.Width {
		case 16:
			return "INT2"
		case 32:
			return "INT4"
		}
		return "INT8"
	case Float:
		return "FLOAT8"
	case Decimal:
		if t.Width > 0 {
			return fmt.Sprintf("DECIMAL(%d,%d)", t.Width, t.Scale)
		}
		return "DECIMAL"
	case String:
		if t.Width > 0 {
			return fmt.Sprintf("VARCHAR(%d)", t.Width)
		}
		return "TEXT"
	case Bytes:
		return "BYTEA"
	case Date:
		return "DATE"
	case Timestamp:
		if t.TZ {
			return "TIMESTAMPTZ"
		}
		return "TIMESTAMP"
	}
	return "UNKNOWN"
}

// OID returns the Postgres type OID.
func (t T) OID() uint32 {
	switch t.Family {
	case Bool:
		return 16
	case Int:
		switch t.Width {
		case 16:
			return 21
		case 32:
			return 23
		}
		return 20
	case Float:
		return 701
	case Decimal:
		return 1700
	case String:
		if t.Width > 0 {
			return 1043
		}
		return 25
	case Bytes:
		return 17
	case Date:
		return 1082
	case Timestamp:
		if t.TZ {
			return 1184
		}
		return 1114
	}
	return 25
}

// FromOID maps a client-supplied parameter OID to a type (Unknown if 0 or
// unsupported).
func FromOID(oid uint32) T {
	switch oid {
	case 16:
		return TBool
	case 21:
		return TInt2
	case 23, 26:
		return TInt4
	case 20:
		return TInt8
	case 700, 701:
		return TFloat
	case 1700:
		return TDecimal
	case 25, 1043, 1042, 19:
		return TString
	case 17:
		return TBytes
	case 1082:
		return TDate
	case 1114:
		return TTimestamp
	case 1184:
		return T{Family: Timestamp, TZ: true}
	}
	return TUnknown
}

// FromAST converts a parsed type.
func FromAST(a *ast.Type) (T, error) {
	switch a.Kind {
	case ast.TypeInt2:
		return TInt2, nil
	case ast.TypeInt4:
		return TInt4, nil
	case ast.TypeInt8:
		return TInt8, nil
	case ast.TypeFloat4, ast.TypeFloat8:
		return TFloat, nil
	case ast.TypeDecimal:
		return T{Family: Decimal, Width: a.Precision, Scale: a.Scale}, nil
	case ast.TypeText:
		return TString, nil
	case ast.TypeVarchar, ast.TypeChar:
		return T{Family: String, Width: a.Length}, nil
	case ast.TypeBool:
		return TBool, nil
	case ast.TypeTimestamp:
		return TTimestamp, nil
	case ast.TypeTimestampTZ:
		return T{Family: Timestamp, TZ: true}, nil
	case ast.TypeDate:
		return TDate, nil
	case ast.TypeBytes:
		return TBytes, nil
	}
	return T{}, pgerr.New(pgerr.FeatureNotSupported, "type %s is not supported", a.String())
}

// Compare compares two non-NULL datums of the same physical class.
func Compare(a, b Datum) int {
	switch x := a.(type) {
	case int64:
		y := b.(int64)
		if x < y {
			return -1
		} else if x > y {
			return 1
		}
		return 0
	case float64:
		y := b.(float64)
		if x < y {
			return -1
		} else if x > y {
			return 1
		}
		if x == y {
			return 0
		}
		// NaN sorts first
		xn, yn := math.IsNaN(x), math.IsNaN(y)
		if xn && yn {
			return 0
		} else if xn {
			return -1
		}
		return 1
	case string:
		return strings.Compare(x, b.(string))
	case bool:
		y := b.(bool)
		if x == y {
			return 0
		} else if !x {
			return -1
		}
		return 1
	}
	panic(fmt.Sprintf("types.Compare: bad datum %T", a))
}

// CompareNullable orders NULL before everything else.
func CompareNullable(a, b Datum) int {
	if a == nil {
		if b == nil {
			return 0
		}
		return -1
	}
	if b == nil {
		return 1
	}
	return Compare(a, b)
}

const microsPerDay = 86400 * 1000000

var tsLayouts = []string{
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02T15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05.999999999Z07",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02T15:04:05.999999999",
	"2006-01-02 15:04",
	"2006-01-02",
}

func parseTimestamp(s string) (int64, error) {
	s = strings.TrimSpace(s)
	for _, l := range tsLayouts {
		if t, err := time.Parse(l, s); err == nil {
			return t.UnixMicro(), nil
		}
	}
	return 0, pgerr.New(pgerr.InvalidDatetimeFormat, "invalid input syntax for type timestamp: %q", s)
}

func parseDate(s string) (int64, error) {
	s = strings.TrimSpace(s)
	t, err := time.Parse("2006-01-02", s)
	if err != nil {
		us, err2 := parseTimestamp(s)
		if err2 != nil {
			return 0, pgerr.New(pgerr.InvalidDatetimeFormat, "invalid input syntax for type date: %q", s)
		}
		return floorDiv(us, microsPerDay), nil
	}
	return t.Unix() / 86400, nil
}

func floorDiv(a, b int64) int64 {
	q := a / b
	if (a%b != 0) && ((a < 0) != (b < 0)) {
		q--
	}
	return q
}

// Parse converts the text form of a value to a datum of type t.
func Parse(s string, t T) (Datum, error) {
	switch t.Family {
	case Unknown, String, Bytes:
		if t.Family == Bytes && strings.HasPrefix(s, `\x`) {
			b := make([]byte, 0, len(s)/2)
			for i := 2; i+1 < len(s); i += 2 {
				v, err := strconv.ParseUint(s[i:i+2], 16, 8)
				if err != nil {
					return nil, pgerr.New(pgerr.InvalidTextRepresentation, "invalid hexadecimal data")
				}
				b = append(b, byte(v))
			}
			return string(b), nil
		}
		return s, nil
	case Bool:
		switch strings.ToLower(strings.TrimSpace(s)) {
		case "t", "true", "y", "yes", "on", "1":
			return true, nil
		case "f", "false", "n", "no", "off", "0":
			return false, nil
		}
		return nil, pgerr.New(pgerr.InvalidTextRepresentation, "invalid input syntax for type boolean: %q", s)
	case Int:
		v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
		if err != nil {
			if ne, ok := err.(*strconv.NumError); ok && ne.Err == strconv.ErrRange {
				return nil, pgerr.New(pgerr.NumericValueOutOfRange, "value %q is out of range for type bigint", s)
			}
			return nil, pgerr.New(pgerr.InvalidTextRepresentation, "invalid input syntax for type integer: %q", s)
		}
		return v, nil
	case Float, Decimal:
		v, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
		if err != nil {
			return nil, pgerr.New(pgerr.InvalidTextRepresentation, "invalid input syntax for type numeric: %q", s)
		}
		return v, nil
	case Date:
		v, err := parseDate(s)
		if err != nil {
			return nil, err
		}
		return v, nil
	case Timestamp:
		v, err := parseTimestamp(s)
		if err != nil {
			return nil, err
		}
		return v, nil
	}
	return nil, pgerr.New(pgerr.InternalError, "cannot parse type %s", t)
}

// Format returns the text form of a non-NULL datum.
func Format(d Datum, t T) string {
	switch x := d.(type) {
	case nil:
		return "NULL"
	case int64:
		switch t.Family {
		case Date:
			return time.Unix(x*86400, 0).UTC().Format("2006-01-02")
		case Timestamp:
			tm := time.UnixMicro(x).UTC()
			if t.TZ {
				return tm.Format("2006-01-02 15:04:05.999999-07")
			}
			return tm.Format("2006-01-02 15:04:05.999999")
		}
		return strconv.FormatInt(x, 10)
	case float64:
		if t.Family == Decimal {
			if math.IsNaN(x) {
				return "NaN"
			}
			if t.Width > 0 {
				return strconv.FormatFloat(x, 'f', t.Scale, 64)
			}
			return strconv.FormatFloat(x, 'f', -1, 64)
		}
		switch {
		case math.IsNaN(x):
			return "NaN"
		case math.IsInf(x, 1):
			return "Infinity"
		case math.IsInf(x, -1):
			return "-Infinity"
		}
		return strconv.FormatFloat(x, 'g', -1, 64)
	case string:
		if t.Family == Bytes {
			const hex = "0123456789abcdef"
			b := make([]byte, 0, 2+2*len(x))
			b = append(b, '\\', 'x')
			for i := 0; i < len(x); i++ {
				b = append(b, hex[x[i]>>4], hex[x[i]&15])
			}
			return string(b)
		}
		return x
	case bool:
		if x {
			return "true"
		}
		return "false"
	}
	return fmt.Sprint(d)
}

func intRangeErr(t T) error {
	name := "bigint"
	switch t.Width {
	case 16:
		name = "smallint"
	case 32:
		name = "integer"
	}
	return pgerr.New(pgerr.NumericValueOutOfRange, "%s out of range", name)
}

// CheckIntRange verifies v fits t (an Int type).
func CheckIntRange(v int64, t T) error {
	switch t.Width {
	case 16:
		if v < math.MinInt16 || v > math.MaxInt16 {
			return intRangeErr(t)
		}
	case 32:
		if v < math.MinInt32 || v > math.MaxInt32 {
			return intRangeErr(t)
		}
	}
	return nil
}

// RoundScale rounds f to the given number of decimal places.
func RoundScale(f float64, scale int) float64 {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return f
	}
	p := math.Pow(10, float64(scale))
	r := math.Round(f*p) / p
	if math.IsInf(r, 0) || math.IsNaN(r) {
		return f
	}
	return r
}

// Cast converts d (of type from) to type to. Strings longer than a VARCHAR(n)
// target are truncated (explicit cast semantics); use AssignCast for column
// assignment.
func Cast(d Datum, from, to T) (Datum, error) {
	if d == nil {
		return nil, nil
	}
	switch to.Family {
	case Unknown:
		return d, nil
	case Int:
		var v int64
		switch x := d.(type) {
		case int64:
			if from.Family != Int && from.Family != Unknown {
				return nil, castErr(from, to)
			}
			v = x
		case float64:
			if math.IsNaN(x) || x < -9.3e18 || x > 9.3e18 {
				return nil, intRangeErr(to)
			}
			v = int64(math.RoundToEven(x))
		case bool:
			if x {
				v = 1
			}
		case string:
			p, err := Parse(x, to)
			if err != nil {
				return nil, err
			}
			v = p.(int64)
		}
		if err := CheckIntRange(v, to); err != nil {
			return nil, err
		}
		return v, nil
	case Float, Decimal:
		var f float64
		switch x := d.(type) {
		case int64:
			if from.Family != Int && from.Family != Unknown {
				return nil, castErr(from, to)
			}
			f = float64(x)
		case float64:
			f = x
		case string:
			p, err := Parse(x, to)
			if err != nil {
				return nil, err
			}
			f = p.(float64)
		default:
			return nil, castErr(from, to)
		}
		if to.Family == Decimal && to.Width > 0 {
			f = RoundScale(f, to.Scale)
			if math.Abs(f) >= math.Pow(10, float64(to.Width-to.Scale)) {
				return nil, pgerr.New(pgerr.NumericValueOutOfRange, "numeric field overflow")
			}
		}
		return f, nil
	case String:
		s := Format(d, from)
		if to.Width > 0 && len(s) > to.Width {
			if r := []rune(s); len(r) > to.Width {
				s = string(r[:to.Width])
			}
		}
		return s, nil
	case Bytes:
		if s, ok := d.(string); ok {
			if from.Family == Bytes {
				return s, nil
			}
			return Parse(s, to)
		}
	case Bool:
		switch x := d.(type) {
		case bool:
			return x, nil
		case int64:
			if from.Family == Int {
				return x != 0, nil
			}
		case string:
			return Parse(x, to)
		}
	case Date:
		switch x := d.(type) {
		case int64:
			switch from.Family {
			case Date:
				return x, nil
			case Timestamp:
				return floorDiv(x, microsPerDay), nil
			}
		case string:
			return Parse(x, to)
		}
	case Timestamp:
		switch x := d.(type) {
		case int64:
			switch from.Family {
			case Timestamp:
				return x, nil
			case Date:
				return x * microsPerDay, nil
			}
		case string:
			return Parse(x, to)
		}
	}
	return nil, castErr(from, to)
}

func castErr(from, to T) error {
	return pgerr.New(pgerr.DatatypeMismatch, "cannot cast type %s to %s", from, to)
}

// AssignCast is Cast for storing into a column: over-long strings are an
// error (22001) instead of being truncated.
func AssignCast(d Datum, from, to T) (Datum, error) {
	if d == nil {
		return nil, nil
	}
	if to.Family == String && to.Width > 0 {
		s := Format(d, from)
		if len(s) > to.Width && len([]rune(s)) > to.Width {
			return nil, pgerr.New(pgerr.StringDataRightTruncation, "value too long for type character varying(%d)", to.Width)
		}
		return s, nil
	}
	return Cast(d, from, to)
}

// CanCast reports whether a cast between families is defined at all.
func CanCast(from, to T) bool {
	if from.Family == Unknown || to.Family == Unknown || from.Family == to.Family {
		return true
	}
	if from.Family == String || to.Family == String {
		return true
	}
	switch to.Family {
	case Int:
		return from.IsNumeric() || from.Family == Bool
	case Float, Decimal:
		return from.IsNumeric()
	case Bool:
		return from.Family == Int
	case Date:
		return from.Family == Timestamp
	case Timestamp:
		return from.Family == Date
	}
	return false
}

// ToWire converts a datum to the Go value handed to pgwire.
func ToWire(d Datum, t T) any {
	if d == nil {
		return nil
	}
	switch t.Family {
	case Decimal:
		return Format(d, t)
	case Bytes:
		return []byte(d.(string))
	case Date:
		return time.Unix(d.(int64)*86400, 0).UTC()
	case Timestamp:
		return time.UnixMicro(d.(int64)).UTC()
	}
	return d
}

// FromWire converts a decoded pgwire parameter to a datum of type t.
func FromWire(v any, t T) (Datum, error) {
	switch x := v.(type) {
	case nil:
		return nil, nil
	case int64:
		return Cast(x, TInt8, orText(t, TInt8))
	case float64:
		return Cast(x, TFloat, orText(t, TFloat))
	case bool:
		return Cast(x, TBool, orText(t, TBool))
	case string:
		return Cast(x, TUnknown, orText(t, TString))
	case []byte:
		if t.Family == Bytes {
			return string(x), nil
		}
		return Cast(string(x), TUnknown, orText(t, TString))
	case time.Time:
		us := x.UnixMicro()
		if t.Family == Date {
			_, off := x.Zone()
			return floorDiv(us+int64(off)*1e6, microsPerDay), nil
		}
		return Cast(us, TTimestamp, orText(t, TTimestamp))
	}
	return nil, pgerr.New(pgerr.DatatypeMismatch, "unsupported parameter type %T", v)
}

func orText(t, def T) T {
	if t.Family == Unknown {
		return def
	}
	return t
}
