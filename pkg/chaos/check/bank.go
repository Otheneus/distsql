package check

import "fmt"

// BankOpts configures CheckBank.
type BankOpts struct {
	// Total is the expected sum of all balances.
	Total int
	// Accounts, if > 0, is the number of accounts every read must cover.
	Accounts int
	// AllowNegative permits negative balances.
	AllowNegative bool
}

// BankError describes one read that violated the invariant.
type BankError struct {
	Op      int    // history index
	Kind    string // "wrong-total", "negative-balance", "wrong-account-count", "duplicate-account"
	Total   int
	Message string
}

// BankResult is the outcome of CheckBank.
type BankResult struct {
	Valid  bool
	Reads  int
	Errors []BankError
}

// CheckBank checks the bank invariant: every committed read of all accounts
// must observe the same total. A bank read is an OK operation consisting
// only of register reads (one per account, balance in Value; Nil counts as
// zero). Other operations (transfers) are ignored.
func CheckBank(h History, o BankOpts) BankResult {
	res := BankResult{Valid: true}
	for i, op := range h {
		if op.Type != OK || len(op.Txn) == 0 {
			continue
		}
		allReads := true
		for _, m := range op.Txn {
			if m.F != FRead {
				allReads = false
				break
			}
		}
		if !allReads {
			continue
		}
		res.Reads++
		fail := func(kind string, total int, format string, a ...interface{}) {
			res.Valid = false
			res.Errors = append(res.Errors, BankError{Op: i, Kind: kind, Total: total, Message: fmt.Sprintf(format, a...)})
		}
		total := 0
		seen := make(map[string]struct{}, len(op.Txn))
		for _, m := range op.Txn {
			if _, dup := seen[m.Key]; dup {
				fail("duplicate-account", 0, "op %d read account %s twice", i, m.Key)
				continue
			}
			seen[m.Key] = struct{}{}
			if m.Nil {
				continue
			}
			total += m.Value
			if m.Value < 0 && !o.AllowNegative {
				fail("negative-balance", 0, "op %d saw balance %d on account %s", i, m.Value, m.Key)
			}
		}
		if o.Accounts > 0 && len(seen) != o.Accounts {
			fail("wrong-account-count", total, "op %d read %d accounts, want %d", i, len(seen), o.Accounts)
		}
		if total != o.Total {
			fail("wrong-total", total, "op %d saw total %d, want %d", i, total, o.Total)
		}
	}
	return res
}
