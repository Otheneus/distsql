package opt

import (
	"strings"

	"github.com/Otheneus/distsql/pkg/pgwire/pgerr"
	"github.com/Otheneus/distsql/pkg/sql/exec"
	"github.com/Otheneus/distsql/pkg/sql/types"
)

// subCompiler builds an executable expression for a subquery scalar.
type subCompiler func(s *Scalar, ords map[ColID]int) (exec.Expr, error)

// Compile turns a scalar into a vectorized expression. ords maps column IDs
// to input batch positions.
func Compile(s *Scalar, ords map[ColID]int, sub subCompiler) (exec.Expr, error) {
	args := func() ([]exec.Expr, error) {
		out := make([]exec.Expr, len(s.Args))
		for i, a := range s.Args {
			e, err := Compile(a, ords, sub)
			if err != nil {
				return nil, err
			}
			out[i] = e
		}
		return out, nil
	}
	switch s.Op {
	case OpCol:
		i, ok := ords[s.Col]
		if !ok {
			return nil, pgerr.New(pgerr.InternalError, "column @%d not available in operator input", s.Col)
		}
		return &exec.Col{Idx: i, T: s.T}, nil
	case OpConst:
		return &exec.Const{T: s.T, Val: s.Val}, nil
	case OpPlaceholder:
		return nil, pgerr.New(pgerr.UndefinedParameter, "no value for placeholder $%d", s.Idx)
	case OpSubquery, OpExists, OpInSubquery:
		if sub == nil {
			return nil, pgerr.New(pgerr.FeatureNotSupported, "subquery not allowed in this context")
		}
		return sub(s, ords)
	}
	a, err := args()
	if err != nil {
		return nil, err
	}
	switch s.Op {
	case OpCmp:
		return &exec.Cmp{Op: s.BinOp, L: a[0], R: a[1]}, nil
	case OpArith:
		return &exec.Arith{Op: s.BinOp, L: a[0], R: a[1], T: s.T}, nil
	case OpAnd, OpOr:
		e := a[0]
		for _, x := range a[1:] {
			e = &exec.Logic{Or: s.Op == OpOr, L: e, R: x}
		}
		return e, nil
	case OpNot:
		return &exec.Not{E: a[0]}, nil
	case OpIsNull:
		return &exec.IsNull{E: a[0], Negate: s.Not}, nil
	case OpIn:
		not := s.Not
		return &exec.Func{T: types.TBool, Args: a, Fn: func(_ *exec.Ctx, v []types.Datum) (types.Datum, error) {
			if v[0] == nil {
				return nil, nil
			}
			sawNull := false
			for _, x := range v[1:] {
				if x == nil {
					sawNull = true
				} else if types.Compare(v[0], x) == 0 {
					return !not, nil
				}
			}
			if sawNull {
				return nil, nil
			}
			return not, nil
		}}, nil
	case OpCase:
		c := &exec.Case{T: s.T}
		for i := 0; i+1 < len(a); i += 2 {
			c.Conds = append(c.Conds, a[i])
			c.Thens = append(c.Thens, a[i+1])
		}
		if len(a)%2 == 1 {
			c.Else = a[len(a)-1]
		}
		return c, nil
	case OpCast:
		from, to := s.Args[0].T, s.T
		return &exec.Func{T: to, Args: a, NullOnNull: true, Fn: func(_ *exec.Ctx, v []types.Datum) (types.Datum, error) {
			return types.Cast(v[0], from, to)
		}}, nil
	case OpFunc:
		return &exec.Func{T: s.T, Args: a, Fn: s.Def.Fn, NullOnNull: s.Def.NullOnNull}, nil
	}
	return nil, pgerr.New(pgerr.InternalError, "cannot compile scalar op %d", s.Op)
}

// Inline function definitions for operators that are evaluated row-wise.
var (
	defConcat = &exec.FuncDef{NullOnNull: true, Fn: func(_ *exec.Ctx, a []types.Datum) (types.Datum, error) {
		return a[0].(string) + a[1].(string), nil
	}}
	defLike = &exec.FuncDef{NullOnNull: true, Fn: func(_ *exec.Ctx, a []types.Datum) (types.Datum, error) {
		return exec.LikeMatch(a[0].(string), a[1].(string)), nil
	}}
	defILike = &exec.FuncDef{NullOnNull: true, Fn: func(_ *exec.Ctx, a []types.Datum) (types.Datum, error) {
		return exec.LikeMatch(strings.ToLower(a[0].(string)), strings.ToLower(a[1].(string))), nil
	}}
	defDistinct = &exec.FuncDef{Fn: func(_ *exec.Ctx, a []types.Datum) (types.Datum, error) {
		return types.CompareNullable(a[0], a[1]) != 0, nil
	}}
	defIsTrue = &exec.FuncDef{Fn: func(_ *exec.Ctx, a []types.Datum) (types.Datum, error) {
		return a[0] == true, nil
	}}
	defIsFalse = &exec.FuncDef{Fn: func(_ *exec.Ctx, a []types.Datum) (types.Datum, error) {
		return a[0] == false, nil
	}}
)
