package check

import (
	"fmt"
	"sort"
	"time"

	"github.com/anishathalye/porcupine"
)

type regOpKind uint8

const (
	regRead regOpKind = iota
	regWrite
	regCas
)

type regInput struct {
	kind regOpKind
	key  string
	old  int // cas expected value
	val  int // write value / cas new value
}

type regOutput struct {
	val     int
	null    bool // read found nothing
	unknown bool // indeterminate op: it may or may not have taken effect
}

// regState is comparable, so porcupine's default equality works.
type regState struct {
	val     int
	present bool
}

func regStep(state, input, output interface{}) (bool, interface{}) {
	st := state.(regState)
	in := input.(regInput)
	out := output.(regOutput)
	switch in.kind {
	case regRead:
		if out.unknown {
			return true, st
		}
		if out.null {
			return !st.present, st
		}
		return st.present && st.val == out.val, st
	case regWrite:
		// An indeterminate write is modelled as taking effect at its
		// linearization point; since it never returns, porcupine is free
		// to place it after every other operation, i.e. "never happened".
		return true, regState{val: in.val, present: true}
	case regCas:
		match := st.present && st.val == in.old
		if out.unknown {
			if match {
				return true, regState{val: in.val, present: true}
			}
			return true, st // attempted here and failed: a no-op
		}
		if match {
			return true, regState{val: in.val, present: true}
		}
		return false, st
	}
	return false, st
}

func regDescribeOp(input, output interface{}) string {
	in := input.(regInput)
	out := output.(regOutput)
	suffix := ""
	if out.unknown {
		suffix = " -> ?"
	}
	switch in.kind {
	case regRead:
		if out.unknown {
			return fmt.Sprintf("r(%s)%s", in.key, suffix)
		}
		if out.null {
			return fmt.Sprintf("r(%s) -> nil", in.key)
		}
		return fmt.Sprintf("r(%s) -> %d", in.key, out.val)
	case regWrite:
		return fmt.Sprintf("w(%s, %d)%s", in.key, in.val, suffix)
	default:
		return fmt.Sprintf("cas(%s, %d -> %d)%s", in.key, in.old, in.val, suffix)
	}
}

func regDescribeState(state interface{}) string {
	st := state.(regState)
	if !st.present {
		return "nil"
	}
	return fmt.Sprintf("%d", st.val)
}

// RegisterModel is a single read/write/cas register that starts absent. Keys
// are ignored: every operation in the history addresses the same register.
func RegisterModel() porcupine.Model {
	return porcupine.Model{
		Init:              func() interface{} { return regState{} },
		Step:              regStep,
		DescribeOperation: regDescribeOp,
		DescribeState:     regDescribeState,
	}
}

// KVModel is a set of independent registers, one per key. The history is
// partitioned by key, so checking cost is per-key rather than global.
func KVModel() porcupine.Model {
	m := RegisterModel()
	m.Partition = func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		var keys []string
		for _, op := range history {
			k := op.Input.(regInput).key
			if _, ok := byKey[k]; !ok {
				keys = append(keys, k)
			}
			byKey[k] = append(byKey[k], op)
		}
		sort.Strings(keys)
		out := make([][]porcupine.Operation, 0, len(keys))
		for _, k := range keys {
			out = append(out, byKey[k])
		}
		return out
	}
	return m
}

// RegisterOperations converts a history of single-micro-op register
// operations (r / w / cas) into porcupine operations.
//
//   - Fail operations are dropped: they did not happen. (A cas that failed
//     because of a value mismatch must be recorded as Fail.)
//   - Info / Invoke writes and cas are kept with Return = +infinity (one past
//     the largest timestamp in the history) and an "unknown" output.
//   - Info / Invoke reads are dropped: they have no effect and no result.
func RegisterOperations(h History) ([]porcupine.Operation, error) {
	var maxT int64
	procs := map[int]int{}
	for _, op := range h {
		if op.Call > maxT {
			maxT = op.Call
		}
		if op.Type == OK || op.Type == Fail {
			if op.Return > maxT {
				maxT = op.Return
			}
		}
		if _, ok := procs[op.Process]; !ok {
			procs[op.Process] = len(procs)
		}
	}
	inf := maxT + 1
	nextClient := len(procs)
	ops := make([]porcupine.Operation, 0, len(h))
	for i, op := range h {
		if op.Type == Fail {
			continue
		}
		if len(op.Txn) != 1 {
			return nil, fmt.Errorf("check: op %d: register histories need exactly one micro-op, got %d", i, len(op.Txn))
		}
		m := op.Txn[0]
		in := regInput{key: m.Key, val: m.Value, old: m.Old}
		switch m.F {
		case FRead:
			in.kind = regRead
			in.val = 0
		case FWrite:
			in.kind = regWrite
		case FCas:
			in.kind = regCas
		default:
			return nil, fmt.Errorf("check: op %d: unsupported register micro-op %q", i, m.F)
		}
		po := porcupine.Operation{Input: in, Call: op.Call, Metadata: i}
		switch op.Type {
		case OK:
			if op.Return < op.Call {
				return nil, fmt.Errorf("check: op %d: return %d before call %d", i, op.Return, op.Call)
			}
			po.ClientId = procs[op.Process]
			po.Return = op.Return
			po.Output = regOutput{val: m.Value, null: m.Nil}
		case Info, Invoke:
			if in.kind == regRead {
				continue
			}
			// A process that hit an indeterminate result may keep issuing
			// operations; give the open-ended op its own lane so client
			// timelines never overlap in the visualization.
			po.ClientId = nextClient
			nextClient++
			po.Return = inf
			po.Output = regOutput{unknown: true}
		default:
			return nil, fmt.Errorf("check: op %d: bad type %q", i, op.Type)
		}
		ops = append(ops, po)
	}
	return ops, nil
}

// LinResult is the outcome of a linearizability check.
type LinResult struct {
	Valid   bool   // a linearization exists
	Unknown bool   // the check timed out; Valid is false but nothing was proven
	Ops     int    // operations checked (after dropping failed ops / open reads)
	VizPath string // where the HTML visualization was written, if it was
}

// CheckLinearizable checks h against model (RegisterModel or KVModel).
// timeout 0 means no limit. If the history is not shown linearizable and
// vizPath is non-empty, porcupine's HTML visualization is written there.
func CheckLinearizable(h History, model porcupine.Model, timeout time.Duration, vizPath string) (LinResult, error) {
	ops, err := RegisterOperations(h)
	if err != nil {
		return LinResult{}, err
	}
	res, info := porcupine.CheckOperationsVerbose(model, ops, timeout)
	out := LinResult{Valid: res == porcupine.Ok, Unknown: res == porcupine.Unknown, Ops: len(ops)}
	if !out.Valid && vizPath != "" {
		if err := porcupine.VisualizePath(model, info, vizPath); err != nil {
			return out, fmt.Errorf("check: writing visualization: %w", err)
		}
		out.VizPath = vizPath
	}
	return out, nil
}

// CheckRegister checks a single-register history.
func CheckRegister(h History, timeout time.Duration, vizPath string) (LinResult, error) {
	return CheckLinearizable(h, RegisterModel(), timeout, vizPath)
}

// CheckKV checks a multi-key register history, partitioned by key.
func CheckKV(h History, timeout time.Duration, vizPath string) (LinResult, error) {
	return CheckLinearizable(h, KVModel(), timeout, vizPath)
}
