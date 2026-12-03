package check

import (
	"bytes"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
)

func TestRecorderConcurrent(t *testing.T) {
	r := NewRecorder()
	const procs, per = 8, 200
	var wg sync.WaitGroup
	for p := 0; p < procs; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for i := 0; i < per; i++ {
				id := r.Invoke(p, []MicroOp{Append("x", p*per+i), ReadList("x", nil)})
				switch i % 3 {
				case 0:
					if err := r.OK(id, []MicroOp{Append("x", p*per+i), ReadList("x", []int{p*per + i})}); err != nil {
						t.Error(err)
					}
				case 1:
					if err := r.Fail(id, "aborted"); err != nil {
						t.Error(err)
					}
				default:
					if err := r.Info(id, "timeout"); err != nil {
						t.Error(err)
					}
				}
			}
		}(p)
	}
	wg.Wait()
	h := r.History()
	if len(h) != procs*per || r.Len() != procs*per {
		t.Fatalf("got %d ops, want %d", len(h), procs*per)
	}
	seen := map[int64]bool{}
	for i, op := range h {
		if op.Index != i {
			t.Fatalf("op %d has index %d", i, op.Index)
		}
		if op.Type == Invoke {
			t.Fatalf("op %d still open", i)
		}
		if op.Return <= op.Call {
			t.Fatalf("op %d: return %d <= call %d", i, op.Return, op.Call)
		}
		for _, ts := range []int64{op.Call, op.Return} {
			if seen[ts] {
				t.Fatalf("timestamp %d used twice", ts)
			}
			seen[ts] = true
		}
	}
}

func TestRecorderErrorsAndSnapshot(t *testing.T) {
	r := NewRecorder()
	clock := int64(0)
	r.now = func() int64 { return clock } // frozen clock: ticks must still advance
	id := r.Invoke(1, []MicroOp{ReadList("x", nil)})
	open := r.Invoke(2, []MicroOp{Append("x", 1)})
	if err := r.OK(id, []MicroOp{ReadList("x", []int{1})}); err != nil {
		t.Fatal(err)
	}
	if err := r.OK(id, nil); err == nil {
		t.Fatal("double completion must fail")
	}
	if err := r.Fail(99, ""); err == nil {
		t.Fatal("unknown id must fail")
	}
	if err := r.Complete(open, Invoke, nil, ""); err == nil {
		t.Fatal("completing as invoke must fail")
	}
	h := r.History()
	if h[open].Type != Invoke {
		t.Fatalf("open op has type %s", h[open].Type)
	}
	if !(h[0].Call < h[1].Call && h[1].Call < h[0].Return) {
		t.Fatalf("timestamps not strictly increasing: %+v", h)
	}
	// The snapshot is a deep copy.
	h[0].Txn[0].Result[0] = 42
	if r.History()[0].Txn[0].Result[0] != 1 {
		t.Fatal("History() aliases recorder state")
	}
}

func TestJSONLRoundTrip(t *testing.T) {
	h := History{
		{Index: 0, Process: 1, Type: OK, Call: 1, Return: 5, Txn: []MicroOp{Append("x", 1), ReadList("x", []int{1})}},
		{Index: 1, Process: 2, Type: Fail, Call: 2, Return: 6, Txn: []MicroOp{Cas("r", 0, 3)}, Err: "mismatch"},
		{Index: 2, Process: 3, Type: Info, Call: 3, Txn: []MicroOp{Write("r", 0)}},
		{Index: 3, Process: 4, Type: OK, Call: 7, Return: 8, Txn: []MicroOp{ReadRegNil("r"), ReadReg("q", 0)}},
		{Index: 4, Process: 5, Type: Invoke, Call: 9, Txn: []MicroOp{ReadList("y", nil)}},
	}
	var buf bytes.Buffer
	if err := h.WriteJSONL(&buf); err != nil {
		t.Fatal(err)
	}
	if n := bytes.Count(buf.Bytes(), []byte("\n")); n != len(h) {
		t.Fatalf("%d lines, want %d", n, len(h))
	}
	got, err := ReadJSONL(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, h) {
		t.Fatalf("round trip mismatch:\n got %+v\nwant %+v", got, h)
	}

	path := filepath.Join(t.TempDir(), "h.jsonl")
	if err := h.SaveJSONL(path); err != nil {
		t.Fatal(err)
	}
	got, err = LoadJSONL(path)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, h) {
		t.Fatal("file round trip mismatch")
	}

	if _, err := ReadJSONL(bytes.NewBufferString(`{"type":"bogus"}` + "\n")); err == nil {
		t.Fatal("bad type must be rejected")
	}
	if _, err := ReadJSONL(bytes.NewBufferString("{not json")); err == nil {
		t.Fatal("malformed line must be rejected")
	}
}

func TestBank(t *testing.T) {
	read := func(i int, bal ...int) Op {
		op := Op{Index: i, Type: OK, Call: int64(i), Return: int64(i) + 1}
		for a, b := range bal {
			op.Txn = append(op.Txn, ReadReg(string(rune('a'+a)), b))
		}
		return op
	}
	transfer := Op{Type: OK, Txn: []MicroOp{Write("a", 5), Write("b", 15)}}
	good := History{read(0, 10, 10, 10), transfer, read(2, 5, 15, 10), read(3, 0, 0, 30)}
	if res := CheckBank(good, BankOpts{Total: 30, Accounts: 3}); !res.Valid || res.Reads != 3 {
		t.Fatalf("valid bank history rejected: %+v", res)
	}

	kinds := func(res BankResult) map[string]int {
		m := map[string]int{}
		for _, e := range res.Errors {
			m[e.Kind]++
		}
		return m
	}
	// A read that saw one side of a transfer.
	res := CheckBank(History{read(0, 10, 10, 10), read(1, 5, 10, 10)}, BankOpts{Total: 30, Accounts: 3})
	if res.Valid || kinds(res)["wrong-total"] != 1 || res.Errors[0].Op != 1 || res.Errors[0].Total != 25 {
		t.Fatalf("wrong total not flagged: %+v", res)
	}
	res = CheckBank(History{read(0, -5, 25, 10)}, BankOpts{Total: 30})
	if res.Valid || kinds(res)["negative-balance"] != 1 {
		t.Fatalf("negative balance not flagged: %+v", res)
	}
	if res := CheckBank(History{read(0, -5, 25, 10)}, BankOpts{Total: 30, AllowNegative: true}); !res.Valid {
		t.Fatalf("negative balance should be allowed: %+v", res)
	}
	res = CheckBank(History{read(0, 10, 20)}, BankOpts{Total: 30, Accounts: 3})
	if res.Valid || kinds(res)["wrong-account-count"] != 1 {
		t.Fatalf("missing account not flagged: %+v", res)
	}
	// Failed and indeterminate reads are not observations.
	bad := read(0, 1, 1, 1)
	bad.Type = Fail
	bad2 := read(1, 1, 1, 1)
	bad2.Type = Info
	if res := CheckBank(History{bad, bad2}, BankOpts{Total: 30}); !res.Valid || res.Reads != 0 {
		t.Fatalf("non-ok reads must be ignored: %+v", res)
	}
}
