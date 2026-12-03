package exec

import (
	"crypto/rand"
	"fmt"
	"math"
	mrand "math/rand"
	"strings"
	"time"

	"github.com/Otheneus/distsql/pkg/pgwire/pgerr"
	"github.com/Otheneus/distsql/pkg/sql/types"
)

// Version is reported by version() and SHOW server_version.
const Version = "PostgreSQL 14.0 (distsql 0.1)"

// FuncDef describes a builtin scalar function.
type FuncDef struct {
	MinArgs, MaxArgs int // MaxArgs < 0: variadic
	// ArgT gives the type an untyped argument (string literal/placeholder)
	// takes; the last entry repeats. nil = TEXT.
	ArgT []types.T
	// Ret computes the result type from the argument types.
	Ret        func(args []types.T) types.T
	Fn         RowFn
	NullOnNull bool
	Volatile   bool // not constant-foldable
	Unify      bool // all arguments are cast to a common type first
	Coerce     bool // every argument is cast to its ArgT (TEXT if ArgT is nil)
}

func fixed(t types.T) func([]types.T) types.T { return func([]types.T) types.T { return t } }
func first(a []types.T) types.T {
	for _, t := range a {
		if t.Family != types.Unknown {
			return t
		}
	}
	if len(a) > 0 {
		return types.TString
	}
	return types.TUnknown
}

func toF(d types.Datum) float64 {
	switch x := d.(type) {
	case int64:
		return float64(x)
	case float64:
		return x
	}
	return 0
}

func mathFn(f func(float64) float64) *FuncDef {
	return &FuncDef{MinArgs: 1, MaxArgs: 1, ArgT: []types.T{types.TFloat}, NullOnNull: true,
		Ret: func(a []types.T) types.T {
			if a[0].Family == types.Decimal {
				return types.TDecimal
			}
			return types.TFloat
		},
		Fn: func(_ *Ctx, a []types.Datum) (types.Datum, error) {
			r := f(toF(a[0]))
			if math.IsNaN(r) {
				return nil, pgerr.New(pgerr.NumericValueOutOfRange, "argument out of range")
			}
			return r, nil
		}}
}

// roundFn keeps integers as integers.
func roundFn(f func(float64) float64) *FuncDef {
	return &FuncDef{MinArgs: 1, MaxArgs: 2, ArgT: []types.T{types.TDecimal, types.TInt8}, NullOnNull: true,
		Ret: func(a []types.T) types.T {
			if a[0].Family == types.Int || a[0].Family == types.Float {
				return a[0]
			}
			return types.TDecimal
		},
		Fn: func(_ *Ctx, a []types.Datum) (types.Datum, error) {
			if i, ok := a[0].(int64); ok {
				return i, nil
			}
			x := a[0].(float64)
			if len(a) == 2 {
				p := math.Pow(10, float64(a[1].(int64)))
				return f(x*p) / p, nil
			}
			return f(x), nil
		}}
}

func strFn(n int, f func(a []types.Datum) types.Datum, ret types.T, argT ...types.T) *FuncDef {
	return &FuncDef{MinArgs: n, MaxArgs: n, ArgT: argT, NullOnNull: true, Coerce: true, Ret: fixed(ret),
		Fn: func(_ *Ctx, a []types.Datum) (types.Datum, error) { return f(a), nil }}
}

func sessFn(ret types.T, f func(ctx *Ctx) types.Datum) *FuncDef {
	return &FuncDef{Ret: fixed(ret), Fn: func(ctx *Ctx, _ []types.Datum) (types.Datum, error) { return f(ctx), nil }}
}

var tstz = types.T{Family: types.Timestamp, TZ: true}

func nowFn() *FuncDef {
	return sessFn(tstz, func(ctx *Ctx) types.Datum { return ctx.Now.UnixMicro() })
}

func str(d types.Datum) string {
	if s, ok := d.(string); ok {
		return s
	}
	return fmt.Sprint(d)
}

func substr(a []types.Datum) types.Datum {
	r := []rune(a[0].(string))
	start := int(a[1].(int64)) - 1
	end := len(r)
	if len(a) == 3 {
		end = start + int(a[2].(int64))
	}
	start = max(start, 0)
	end = min(end, len(r))
	if start >= end {
		return ""
	}
	return string(r[start:end])
}

func extract(field string, us int64) (types.Datum, error) {
	t := time.UnixMicro(us).UTC()
	switch strings.ToLower(field) {
	case "year":
		return float64(t.Year()), nil
	case "month":
		return float64(t.Month()), nil
	case "day":
		return float64(t.Day()), nil
	case "hour":
		return float64(t.Hour()), nil
	case "minute":
		return float64(t.Minute()), nil
	case "second":
		return float64(t.Second()) + float64(t.Nanosecond())/1e9, nil
	case "dow":
		return float64(t.Weekday()), nil
	case "doy":
		return float64(t.YearDay()), nil
	case "quarter":
		return float64((int(t.Month())-1)/3 + 1), nil
	case "epoch":
		return float64(us) / 1e6, nil
	}
	return nil, pgerr.New(pgerr.InvalidParameterValue, "unit %q not recognized", field)
}

func dateTrunc(field string, us int64) (types.Datum, error) {
	t := time.UnixMicro(us).UTC()
	y, m, d := t.Date()
	var r time.Time
	switch strings.ToLower(field) {
	case "year":
		r = time.Date(y, 1, 1, 0, 0, 0, 0, time.UTC)
	case "month":
		r = time.Date(y, m, 1, 0, 0, 0, 0, time.UTC)
	case "day":
		r = time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
	case "hour":
		r = t.Truncate(time.Hour)
	case "minute":
		r = t.Truncate(time.Minute)
	case "second":
		r = t.Truncate(time.Second)
	default:
		return nil, pgerr.New(pgerr.InvalidParameterValue, "unit %q not recognized", field)
	}
	return r.UnixMicro(), nil
}

var tsArg = []types.T{types.TString, types.TTimestamp}

// Funcs is the builtin scalar function registry.
var Funcs = map[string]*FuncDef{}

func init() {
	S, I := types.TString, types.TInt8
	reg := func(d *FuncDef, names ...string) {
		for _, n := range names {
			Funcs[n] = d
		}
	}
	reg(&FuncDef{MinArgs: 1, MaxArgs: 1, ArgT: []types.T{types.TDecimal}, NullOnNull: true, Ret: first,
		Fn: func(_ *Ctx, a []types.Datum) (types.Datum, error) {
			if i, ok := a[0].(int64); ok {
				if i < 0 {
					if i == math.MinInt64 {
						return nil, errOverflow
					}
					return -i, nil
				}
				return i, nil
			}
			return math.Abs(a[0].(float64)), nil
		}}, "abs")
	reg(roundFn(math.Round), "round")
	reg(roundFn(math.Ceil), "ceil", "ceiling")
	reg(roundFn(math.Floor), "floor")
	reg(roundFn(math.Trunc), "trunc")
	reg(mathFn(math.Sqrt), "sqrt")
	reg(mathFn(math.Exp), "exp")
	reg(mathFn(math.Log), "ln")
	reg(&FuncDef{MinArgs: 2, MaxArgs: 2, ArgT: []types.T{types.TFloat}, NullOnNull: true, Ret: fixed(types.TFloat),
		Fn: func(_ *Ctx, a []types.Datum) (types.Datum, error) { return math.Pow(toF(a[0]), toF(a[1])), nil }}, "power", "pow")
	reg(&FuncDef{MinArgs: 1, MaxArgs: 1, ArgT: []types.T{types.TFloat}, NullOnNull: true, Ret: first,
		Fn: func(_ *Ctx, a []types.Datum) (types.Datum, error) {
			f := toF(a[0])
			s := 0.0
			if f > 0 {
				s = 1
			} else if f < 0 {
				s = -1
			}
			if _, ok := a[0].(int64); ok {
				return int64(s), nil
			}
			return s, nil
		}}, "sign")
	reg(&FuncDef{MinArgs: 2, MaxArgs: 2, ArgT: []types.T{I}, NullOnNull: true, Unify: true, Ret: first,
		Fn: func(_ *Ctx, a []types.Datum) (types.Datum, error) {
			if x, ok := a[0].(int64); ok {
				y := a[1].(int64)
				if y == 0 {
					return nil, errDivZero
				}
				if y == -1 {
					return int64(0), nil
				}
				return x % y, nil
			}
			if toF(a[1]) == 0 {
				return nil, errDivZero
			}
			return math.Mod(toF(a[0]), toF(a[1])), nil
		}}, "mod")

	reg(strFn(1, func(a []types.Datum) types.Datum { return int64(len([]rune(a[0].(string)))) }, I), "length", "char_length", "character_length")
	reg(strFn(1, func(a []types.Datum) types.Datum { return strings.ToLower(a[0].(string)) }, S), "lower")
	reg(strFn(1, func(a []types.Datum) types.Datum { return strings.ToUpper(a[0].(string)) }, S), "upper")
	reg(strFn(1, func(a []types.Datum) types.Datum { return strings.TrimSpace(a[0].(string)) }, S), "trim", "btrim")
	reg(strFn(1, func(a []types.Datum) types.Datum { return strings.TrimLeft(a[0].(string), " ") }, S), "ltrim")
	reg(strFn(1, func(a []types.Datum) types.Datum { return strings.TrimRight(a[0].(string), " ") }, S), "rtrim")
	reg(strFn(1, func(a []types.Datum) types.Datum {
		r := []rune(a[0].(string))
		for i, j := 0, len(r)-1; i < j; i, j = i+1, j-1 {
			r[i], r[j] = r[j], r[i]
		}
		return string(r)
	}, S), "reverse")
	reg(strFn(3, func(a []types.Datum) types.Datum {
		return strings.ReplaceAll(a[0].(string), a[1].(string), a[2].(string))
	}, S), "replace")
	reg(strFn(2, func(a []types.Datum) types.Datum {
		i := strings.Index(a[0].(string), a[1].(string))
		if i < 0 {
			return int64(0)
		}
		return int64(len([]rune(a[0].(string)[:i])) + 1)
	}, I), "strpos")
	reg(strFn(2, func(a []types.Datum) types.Datum {
		r := []rune(a[0].(string))
		n := max(min(int(a[1].(int64)), len(r)), 0)
		return string(r[:n])
	}, S, S, I), "left")
	reg(strFn(2, func(a []types.Datum) types.Datum {
		r := []rune(a[0].(string))
		n := max(min(int(a[1].(int64)), len(r)), 0)
		return string(r[len(r)-n:])
	}, S, S, I), "right")
	reg(strFn(2, func(a []types.Datum) types.Datum {
		return strings.Repeat(a[0].(string), max(int(a[1].(int64)), 0))
	}, S, S, I), "repeat")
	reg(&FuncDef{MinArgs: 2, MaxArgs: 3, ArgT: []types.T{S, I}, NullOnNull: true, Coerce: true, Ret: fixed(S),
		Fn: func(_ *Ctx, a []types.Datum) (types.Datum, error) { return substr(a), nil }}, "substr", "substring")
	reg(&FuncDef{MinArgs: 1, MaxArgs: -1, Ret: fixed(S),
		Fn: func(_ *Ctx, a []types.Datum) (types.Datum, error) {
			var b strings.Builder
			for _, x := range a {
				if x != nil {
					b.WriteString(str(x))
				}
			}
			return b.String(), nil
		}}, "concat")

	reg(&FuncDef{MinArgs: 1, MaxArgs: -1, Unify: true, Ret: first,
		Fn: func(_ *Ctx, a []types.Datum) (types.Datum, error) {
			for _, x := range a {
				if x != nil {
					return x, nil
				}
			}
			return nil, nil
		}}, "coalesce", "ifnull")
	reg(&FuncDef{MinArgs: 2, MaxArgs: 2, Unify: true, Ret: first,
		Fn: func(_ *Ctx, a []types.Datum) (types.Datum, error) {
			if a[0] != nil && a[1] != nil && types.Compare(a[0], a[1]) == 0 {
				return nil, nil
			}
			return a[0], nil
		}}, "nullif")
	extreme := func(sign int) *FuncDef {
		return &FuncDef{MinArgs: 1, MaxArgs: -1, Unify: true, Ret: first,
			Fn: func(_ *Ctx, a []types.Datum) (types.Datum, error) {
				var best types.Datum
				for _, x := range a {
					if x != nil && (best == nil || types.Compare(x, best)*sign > 0) {
						best = x
					}
				}
				return best, nil
			}}
	}
	reg(extreme(1), "greatest")
	reg(extreme(-1), "least")

	reg(nowFn(), "now", "current_timestamp", "transaction_timestamp", "statement_timestamp", "localtimestamp", "clock_timestamp")
	reg(sessFn(types.TDate, func(ctx *Ctx) types.Datum { return ctx.Now.Unix() / 86400 }), "current_date")
	reg(sessFn(S, func(*Ctx) types.Datum { return Version }), "version")
	reg(sessFn(S, func(ctx *Ctx) types.Datum { return ctx.Database }), "current_database", "current_catalog")
	reg(sessFn(S, func(*Ctx) types.Datum { return "public" }), "current_schema")
	reg(sessFn(S, func(ctx *Ctx) types.Datum { return ctx.User }), "current_user", "session_user", "user", "current_role")
	reg(sessFn(types.TInt4, func(ctx *Ctx) types.Datum { return int64(ctx.PID) }), "pg_backend_pid")
	reg(&FuncDef{MinArgs: 1, MaxArgs: 2, NullOnNull: true, Ret: fixed(S),
		Fn: func(ctx *Ctx, a []types.Datum) (types.Datum, error) {
			if ctx.Setting != nil {
				if v, ok := ctx.Setting(strings.ToLower(a[0].(string))); ok {
					return v, nil
				}
			}
			if len(a) == 2 {
				return nil, nil
			}
			return nil, pgerr.New(pgerr.UndefinedObject, "unrecognized configuration parameter %q", a[0])
		}}, "current_setting")
	reg(&FuncDef{Ret: fixed(I), Volatile: true, Fn: func(ctx *Ctx, _ []types.Datum) (types.Datum, error) {
		if ctx.UniqueRowID != nil {
			return ctx.UniqueRowID(), nil
		}
		return time.Now().UnixNano(), nil
	}}, "unique_rowid")
	reg(&FuncDef{Ret: fixed(types.TFloat), Volatile: true, Fn: func(*Ctx, []types.Datum) (types.Datum, error) {
		return mrand.Float64(), nil
	}}, "random")
	reg(&FuncDef{Ret: fixed(S), Volatile: true, Fn: func(*Ctx, []types.Datum) (types.Datum, error) {
		var u [16]byte
		_, _ = rand.Read(u[:])
		u[6] = u[6]&0x0f | 0x40
		u[8] = u[8]&0x3f | 0x80
		return fmt.Sprintf("%x-%x-%x-%x-%x", u[0:4], u[4:6], u[6:8], u[8:10], u[10:]), nil
	}}, "gen_random_uuid")
	reg(&FuncDef{MinArgs: 2, MaxArgs: 2, ArgT: tsArg, NullOnNull: true, Coerce: true, Ret: fixed(types.TFloat),
		Fn: func(_ *Ctx, a []types.Datum) (types.Datum, error) { return extract(a[0].(string), a[1].(int64)) }}, "extract", "date_part")
	reg(&FuncDef{MinArgs: 2, MaxArgs: 2, ArgT: tsArg, NullOnNull: true, Coerce: true, Ret: fixed(types.TTimestamp),
		Fn: func(_ *Ctx, a []types.Datum) (types.Datum, error) { return dateTrunc(a[0].(string), a[1].(int64)) }}, "date_trunc")
}
