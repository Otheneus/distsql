package check

import (
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// rop builds a register operation.
func rop(proc int, typ OpType, call, ret int64, m MicroOp) Op {
	return Op{Process: proc, Type: typ, Call: call, Return: ret, Txn: []MicroOp{m}}
}

func mustLin(t *testing.T, h History, kv bool, want bool) LinResult {
	t.Helper()
	var res LinResult
	var err error
	if kv {
		res, err = CheckKV(h, 10*time.Second, "")
	} else {
		res, err = CheckRegister(h, 10*time.Second, "")
	}
	if err != nil {
		t.Fatal(err)
	}
	if res.Unknown {
		t.Fatal("check timed out")
	}
	if res.Valid != want {
		t.Fatalf("linearizable = %v, want %v", res.Valid, want)
	}
	return res
}

func TestRegisterLinearizable(t *testing.T) {
	// Sequential.
	mustLin(t, History{
		rop(0, OK, 0, 1, ReadRegNil("x")),
		rop(0, OK, 2, 3, Write("x", 1)),
		rop(1, OK, 4, 5, ReadReg("x", 1)),
		rop(1, OK, 6, 7, Cas("x", 1, 2)),
		rop(0, OK, 8, 9, ReadReg("x", 2)),
	}, false, true)
	// Concurrent write and reads: both old and new value are fine while
	// the write is in flight.
	mustLin(t, History{
		rop(0, OK, 0, 1, Write("x", 1)),
		rop(0, OK, 2, 10, Write("x", 2)),
		rop(1, OK, 3, 4, ReadReg("x", 1)),
		rop(2, OK, 5, 6, ReadReg("x", 2)),
	}, false, true)
}

func TestRegisterNotLinearizable(t *testing.T) {
	// Stale read: the write of 2 finished before the read started.
	mustLin(t, History{
		rop(0, OK, 0, 1, Write("x", 1)),
		rop(0, OK, 2, 3, Write("x", 2)),
		rop(1, OK, 4, 5, ReadReg("x", 1)),
	}, false, false)
	// Non-monotonic reads during one write: new value, then old value.
	mustLin(t, History{
		rop(0, OK, 0, 1, Write("x", 1)),
		rop(0, OK, 2, 10, Write("x", 2)),
		rop(1, OK, 3, 4, ReadReg("x", 2)),
		rop(2, OK, 5, 6, ReadReg("x", 1)),
	}, false, false)
	// A successful cas whose precondition could never hold.
	mustLin(t, History{
		rop(0, OK, 0, 1, Write("x", 1)),
		rop(1, OK, 2, 3, Cas("x", 5, 6)),
	}, false, false)
	// Reading a value before anything was written.
	mustLin(t, History{
		rop(0, OK, 0, 1, ReadReg("x", 0)),
		rop(1, OK, 2, 3, Write("x", 0)),
	}, false, false)
}

func TestRegisterIndeterminate(t *testing.T) {
	// An info write may take effect arbitrarily late...
	mustLin(t, History{
		rop(0, OK, 0, 1, Write("x", 1)),
		rop(1, Info, 2, 0, Write("x", 2)),
		rop(2, OK, 10, 11, ReadReg("x", 1)),
		rop(2, OK, 12, 13, ReadReg("x", 2)),
	}, false, true)
	// ...or never.
	mustLin(t, History{
		rop(0, OK, 0, 1, Write("x", 1)),
		rop(1, Invoke, 2, 0, Write("x", 2)),
		rop(2, OK, 10, 11, ReadReg("x", 1)),
		rop(2, OK, 12, 13, ReadReg("x", 1)),
	}, false, true)
	// But it cannot take effect before it was invoked.
	mustLin(t, History{
		rop(0, OK, 0, 1, Write("x", 1)),
		rop(2, OK, 2, 3, ReadReg("x", 2)),
		rop(1, Info, 4, 0, Write("x", 2)),
	}, false, false)
	// And once observed it cannot be un-applied.
	mustLin(t, History{
		rop(0, OK, 0, 1, Write("x", 1)),
		rop(1, Info, 2, 0, Write("x", 2)),
		rop(2, OK, 10, 11, ReadReg("x", 2)),
		rop(2, OK, 12, 13, ReadReg("x", 1)),
	}, false, false)
	// Info cas: either outcome is acceptable.
	for _, seen := range []int{1, 2} {
		mustLin(t, History{
			rop(0, OK, 0, 1, Write("x", 1)),
			rop(1, Info, 2, 0, Cas("x", 1, 2)),
			rop(2, OK, 10, 11, ReadReg("x", seen)),
		}, false, true)
	}
	// Failed ops did not happen; info reads are ignored.
	res := mustLin(t, History{
		rop(0, OK, 0, 1, Write("x", 1)),
		rop(1, Fail, 2, 3, Write("x", 2)),
		rop(1, Fail, 4, 5, Cas("x", 9, 3)),
		rop(3, Info, 6, 0, ReadReg("x", 0)),
		rop(2, OK, 10, 11, ReadReg("x", 1)),
	}, false, true)
	if res.Ops != 2 {
		t.Fatalf("checked %d ops, want 2", res.Ops)
	}
	// A "failed" write that is later observed is a violation.
	mustLin(t, History{
		rop(0, OK, 0, 1, Write("x", 1)),
		rop(1, Fail, 2, 3, Write("x", 2)),
		rop(2, OK, 10, 11, ReadReg("x", 2)),
	}, false, false)
}

func TestKVPartitioned(t *testing.T) {
	ok := History{
		rop(0, OK, 0, 1, Write("a", 1)),
		rop(1, OK, 0, 1, Write("b", 1)),
		rop(0, OK, 2, 3, ReadReg("a", 1)),
		rop(1, OK, 2, 3, ReadReg("b", 1)),
		rop(2, OK, 4, 5, ReadRegNil("c")),
	}
	mustLin(t, ok, true, true)
	// The same history is not one single register's history... but with
	// equal values it would be; use distinct values to show keys matter.
	multi := History{
		rop(0, OK, 0, 1, Write("a", 1)),
		rop(0, OK, 2, 3, Write("b", 2)),
		rop(1, OK, 4, 5, ReadReg("a", 1)),
	}
	mustLin(t, multi, true, true)
	mustLin(t, multi, false, false)
	// A violation on one key only.
	bad := append(History{}, ok...)
	bad = append(bad, rop(0, OK, 6, 7, Write("b", 2)), rop(1, OK, 8, 9, ReadReg("b", 1)))
	mustLin(t, bad, true, false)
}

func TestLinearizableVisualization(t *testing.T) {
	path := filepath.Join(t.TempDir(), "viz.html")
	bad := History{
		rop(0, OK, 0, 1, Write("x", 1)),
		rop(0, OK, 2, 3, Write("x", 2)),
		rop(1, Info, 2, 0, Cas("x", 7, 8)),
		rop(1, OK, 4, 5, ReadReg("x", 1)),
	}
	res, err := CheckKV(bad, 0, path)
	if err != nil {
		t.Fatal(err)
	}
	if res.Valid || res.VizPath != path {
		t.Fatalf("unexpected result %+v", res)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(data) < 1000 || !strings.Contains(strings.ToLower(string(data)), "<html") {
		t.Fatalf("visualization looks wrong (%d bytes)", len(data))
	}
	if !strings.Contains(string(data), "cas(x, 7 -") {
		t.Fatal("visualization lacks operation descriptions")
	}
	// No file for a valid history.
	path2 := filepath.Join(t.TempDir(), "none.html")
	res, err = CheckRegister(bad[:2], 0, path2)
	if err != nil || !res.Valid || res.VizPath != "" {
		t.Fatalf("unexpected result %+v %v", res, err)
	}
	if _, err := os.Stat(path2); !os.IsNotExist(err) {
		t.Fatal("visualization written for a valid history")
	}
}

func TestRegisterOperationsErrors(t *testing.T) {
	if _, err := CheckRegister(History{{Type: OK, Txn: []MicroOp{Write("x", 1), Write("y", 1)}}}, 0, ""); err == nil {
		t.Fatal("multi-op txn must be rejected")
	}
	if _, err := CheckRegister(History{{Type: OK, Txn: []MicroOp{Append("x", 1)}}}, 0, ""); err == nil {
		t.Fatal("append must be rejected")
	}
	if _, err := CheckRegister(History{rop(0, OK, 5, 1, Write("x", 1))}, 0, ""); err == nil {
		t.Fatal("return before call must be rejected")
	}
}

// TestLinearizableRealStore drives a mutex-protected map (linearizable) and a
// deliberately stale-reading store from real goroutines through the
// Recorder.
func TestLinearizableRealStore(t *testing.T) {
	run := func(stale bool) History {
		var mu sync.Mutex
		cur := map[string]int{}
		old := map[string]int{}
		rec := NewRecorder()
		var wg sync.WaitGroup
		for p := 0; p < 4; p++ {
			wg.Add(1)
			go func(p int) {
				defer wg.Done()
				rng := rand.New(rand.NewSource(int64(p) + 1))
				for i := 0; i < 150; i++ {
					key := []string{"a", "b"}[rng.Intn(2)]
					switch rng.Intn(3) {
					case 0:
						v := p*1000 + i
						id := rec.Invoke(p, []MicroOp{Write(key, v)})
						mu.Lock()
						old[key] = cur[key]
						cur[key] = v
						mu.Unlock()
						rec.OK(id, nil)
					case 1:
						id := rec.Invoke(p, []MicroOp{ReadReg(key, 0)})
						mu.Lock()
						src := cur
						if stale {
							src = old
						}
						v, ok := src[key]
						mu.Unlock()
						if ok {
							rec.OK(id, []MicroOp{ReadReg(key, v)})
						} else {
							rec.OK(id, []MicroOp{ReadRegNil(key)})
						}
					default:
						mu.Lock()
						exp, ok := cur[key]
						mu.Unlock()
						if !ok {
							continue
						}
						v := p*1000 + i
						id := rec.Invoke(p, []MicroOp{Cas(key, exp, v)})
						mu.Lock()
						hit := cur[key] == exp
						if hit {
							old[key] = cur[key]
							cur[key] = v
						}
						mu.Unlock()
						if hit {
							rec.OK(id, nil)
						} else {
							rec.Fail(id, "cas mismatch")
						}
					}
				}
			}(p)
		}
		wg.Wait()
		return rec.History()
	}
	mustLin(t, run(false), true, true)
	mustLin(t, run(true), true, false)
}
