package check

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"
)

// OpType is the completion status of an operation.
type OpType string

const (
	// Invoke: the operation was invoked and never completed (the recorder
	// was snapshotted, or the process crashed). Checkers treat it as Info.
	Invoke OpType = "invoke"
	// OK: the operation definitely took effect.
	OK OpType = "ok"
	// Fail: the operation definitely did not take effect.
	Fail OpType = "fail"
	// Info: indeterminate, the operation may or may not have taken effect
	// (timeout, connection reset during commit, ...).
	Info OpType = "info"
)

// Micro-op function names.
const (
	FRead   = "r"      // list read (Result) or register read (Value / Nil)
	FAppend = "append" // append Value to the list at Key
	FWrite  = "w"      // register write of Value
	FCas    = "cas"    // register compare-and-set Old -> Value
)

// MicroOp is one step of a transaction.
type MicroOp struct {
	F   string `json:"f"`
	Key string `json:"k"`
	// Value is the appended element (append), the written value (w), the new
	// value (cas) or the value observed by a register read (r).
	Value int `json:"v"`
	// Old is the expected value of a cas.
	Old int `json:"old,omitempty"`
	// Nil marks a register read that found the key absent.
	Nil bool `json:"nil,omitempty"`
	// Result is the list observed by a list-append read.
	Result []int `json:"res,omitempty"`
}

// Append builds an append micro-op.
func Append(key string, v int) MicroOp { return MicroOp{F: FAppend, Key: key, Value: v} }

// ReadList builds a list read micro-op. Pass nil for a not-yet-executed read.
func ReadList(key string, result []int) MicroOp {
	return MicroOp{F: FRead, Key: key, Result: result}
}

// ReadReg builds a register read that observed v.
func ReadReg(key string, v int) MicroOp { return MicroOp{F: FRead, Key: key, Value: v} }

// ReadRegNil builds a register read that observed an absent key.
func ReadRegNil(key string) MicroOp { return MicroOp{F: FRead, Key: key, Nil: true} }

// Write builds a register write.
func Write(key string, v int) MicroOp { return MicroOp{F: FWrite, Key: key, Value: v} }

// Cas builds a register compare-and-set from old to new.
func Cas(key string, old, new int) MicroOp {
	return MicroOp{F: FCas, Key: key, Old: old, Value: new}
}

// Op is one completed (or abandoned) operation: a transaction of micro-ops
// with its invocation and completion times.
type Op struct {
	Index   int    `json:"index"`
	Process int    `json:"process"`
	Type    OpType `json:"type"`
	// Call and Return are monotonic nanosecond timestamps. Return is
	// meaningless for Invoke and Info operations (they never returned).
	Call   int64     `json:"call"`
	Return int64     `json:"return"`
	Txn    []MicroOp `json:"txn"`
	Err    string    `json:"err,omitempty"`
}

// History is a list of operations. Checkers identify transactions by their
// position in the slice.
type History []Op

func cloneTxn(t []MicroOp) []MicroOp {
	out := make([]MicroOp, len(t))
	for i, m := range t {
		if m.Result != nil {
			m.Result = append([]int(nil), m.Result...)
		}
		out[i] = m
	}
	return out
}

// Recorder is a thread-safe history recorder. Workers call Invoke before
// sending an operation and exactly one of OK / Fail / Info afterwards.
type Recorder struct {
	mu    sync.Mutex
	ops   []Op
	start time.Time
	last  int64
	now   func() int64 // test hook; nil = monotonic wall clock
}

// NewRecorder returns an empty recorder.
func NewRecorder() *Recorder { return &Recorder{start: time.Now()} }

// tick returns a strictly increasing timestamp. Caller holds mu.
func (r *Recorder) tick() int64 {
	var t int64
	if r.now != nil {
		t = r.now()
	} else {
		t = time.Since(r.start).Nanoseconds() // monotonic reading
	}
	if t <= r.last {
		t = r.last + 1
	}
	r.last = t
	return t
}

// Invoke records the start of an operation and returns its id.
func (r *Recorder) Invoke(process int, txn []MicroOp) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	id := len(r.ops)
	r.ops = append(r.ops, Op{Index: id, Process: process, Type: Invoke, Call: r.tick(), Txn: cloneTxn(txn)})
	return id
}

// Complete finishes operation id. If txn is non-nil it replaces the invoked
// micro-ops (it should carry the read results). Completing twice or with an
// unknown id is an error.
func (r *Recorder) Complete(id int, typ OpType, txn []MicroOp, errMsg string) error {
	if typ != OK && typ != Fail && typ != Info {
		return fmt.Errorf("check: invalid completion type %q", typ)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if id < 0 || id >= len(r.ops) {
		return fmt.Errorf("check: unknown op id %d", id)
	}
	op := &r.ops[id]
	if op.Type != Invoke {
		return fmt.Errorf("check: op %d already completed as %s", id, op.Type)
	}
	op.Type = typ
	op.Return = r.tick()
	op.Err = errMsg
	if txn != nil {
		op.Txn = cloneTxn(txn)
	}
	return nil
}

// OK completes id as definitely committed, with the executed micro-ops.
func (r *Recorder) OK(id int, txn []MicroOp) error { return r.Complete(id, OK, txn, "") }

// Fail completes id as definitely not applied.
func (r *Recorder) Fail(id int, errMsg string) error { return r.Complete(id, Fail, nil, errMsg) }

// Info completes id as indeterminate.
func (r *Recorder) Info(id int, errMsg string) error { return r.Complete(id, Info, nil, errMsg) }

// History returns a deep-copied snapshot. Operations still in flight have
// type Invoke.
func (r *Recorder) History() History {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(History, len(r.ops))
	for i, op := range r.ops {
		op.Txn = cloneTxn(op.Txn)
		out[i] = op
	}
	return out
}

// Len returns the number of recorded operations.
func (r *Recorder) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.ops)
}

// WriteJSONL writes one JSON object per line.
func (h History) WriteJSONL(w io.Writer) error {
	bw := bufio.NewWriter(w)
	enc := json.NewEncoder(bw)
	for i := range h {
		if err := enc.Encode(&h[i]); err != nil {
			return err
		}
	}
	return bw.Flush()
}

// ReadJSONL reads a history written by WriteJSONL. Blank lines are ignored.
func ReadJSONL(r io.Reader) (History, error) {
	dec := json.NewDecoder(bufio.NewReader(r))
	var h History
	for {
		var op Op
		err := dec.Decode(&op)
		if errors.Is(err, io.EOF) {
			return h, nil
		}
		if err != nil {
			return nil, fmt.Errorf("check: history line %d: %w", len(h)+1, err)
		}
		switch op.Type {
		case Invoke, OK, Fail, Info:
		default:
			return nil, fmt.Errorf("check: history line %d: bad type %q", len(h)+1, op.Type)
		}
		h = append(h, op)
	}
}

// SaveJSONL writes the history to path.
func (h History) SaveJSONL(path string) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	if err := h.WriteJSONL(f); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// LoadJSONL reads a history from path.
func LoadJSONL(path string) (History, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return ReadJSONL(f)
}
