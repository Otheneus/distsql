// Command bench runs a TPC-C-like workload against distsql (or any
// Postgres) over the wire protocol and prints throughput + latency.
//
// It is "TPC-C-like", not TPC-C: smaller scale per warehouse
// (items/customers configurable), no keying/think time, no FKs,
// and the five transaction types at the standard mix
// (45% NewOrder, 43% Payment, 4% OrderStatus, 4% Delivery, 4% StockLevel).
//
//	bench -urls postgres://root@127.0.0.1:26257/db,... -warehouses 4 -load
//	bench -urls ... -warehouses 4 -conns 32 -duration 60s -json out.json
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

var (
	urls       = flag.String("urls", "postgres://root@127.0.0.1:26257/defaultdb?sslmode=disable", "comma-separated node URLs (round-robin)")
	warehouses = flag.Int("warehouses", 2, "number of warehouses")
	items      = flag.Int("items", 1000, "items (TPC-C: 100000)")
	custPerD   = flag.Int("customers", 100, "customers per district (TPC-C: 3000)")
	doLoad     = flag.Bool("load", false, "create schema and load data, then exit")
	conns      = flag.Int("conns", 16, "concurrent client connections")
	duration   = flag.Duration("duration", 30*time.Second, "run length")
	warmup     = flag.Duration("warmup", 5*time.Second, "warmup (not measured)")
	jsonOut    = flag.String("json", "", "write results JSON here")
	seed       = flag.Int64("seed", 1, "rng seed")
	timeline   = flag.String("timeline", "", "write per-second committed txns CSV here")
)

const districts = 10

var schema = []string{
	`CREATE TABLE IF NOT EXISTS warehouse (w_id INT PRIMARY KEY, w_name TEXT, w_tax FLOAT, w_ytd FLOAT)`,
	`CREATE TABLE IF NOT EXISTS district (d_w_id INT, d_id INT, d_name TEXT, d_tax FLOAT, d_ytd FLOAT, d_next_o_id INT, PRIMARY KEY (d_w_id, d_id))`,
	`CREATE TABLE IF NOT EXISTS customer (c_w_id INT, c_d_id INT, c_id INT, c_last TEXT, c_first TEXT, c_balance FLOAT, c_ytd_payment FLOAT, c_payment_cnt INT, c_delivery_cnt INT, c_discount FLOAT, PRIMARY KEY (c_w_id, c_d_id, c_id))`,
	`CREATE INDEX IF NOT EXISTS customer_name ON customer (c_w_id, c_d_id, c_last, c_first)`,
	`CREATE TABLE IF NOT EXISTS item (i_id INT PRIMARY KEY, i_name TEXT, i_price FLOAT)`,
	`CREATE TABLE IF NOT EXISTS stock (s_w_id INT, s_i_id INT, s_quantity INT, s_ytd INT, s_order_cnt INT, PRIMARY KEY (s_w_id, s_i_id))`,
	`CREATE TABLE IF NOT EXISTS orders (o_w_id INT, o_d_id INT, o_id INT, o_c_id INT, o_entry_d TIMESTAMP, o_carrier_id INT, o_ol_cnt INT, PRIMARY KEY (o_w_id, o_d_id, o_id))`,
	`CREATE INDEX IF NOT EXISTS orders_cust ON orders (o_w_id, o_d_id, o_c_id, o_id)`,
	`CREATE TABLE IF NOT EXISTS new_order (no_w_id INT, no_d_id INT, no_o_id INT, PRIMARY KEY (no_w_id, no_d_id, no_o_id))`,
	`CREATE TABLE IF NOT EXISTS order_line (ol_w_id INT, ol_d_id INT, ol_o_id INT, ol_number INT, ol_i_id INT, ol_supply_w_id INT, ol_quantity INT, ol_amount FLOAT, ol_delivery_d TIMESTAMP, PRIMARY KEY (ol_w_id, ol_d_id, ol_o_id, ol_number))`,
}

var lastNames = []string{"BAR", "OUGHT", "ABLE", "PRI", "PRES", "ESE", "ANTI", "CALLY", "ATION", "EING"}

func lastName(n int) string {
	return lastNames[n/100%10] + lastNames[n/10%10] + lastNames[n%10]
}

func main() {
	flag.Parse()
	ctx := context.Background()
	us := strings.Split(*urls, ",")
	if *doLoad {
		if err := load(ctx, us[0]); err != nil {
			log.Fatal(err)
		}
		return
	}
	res := run(ctx, us)
	res.print()
	if *jsonOut != "" {
		b, _ := json.MarshalIndent(res, "", "  ")
		if err := os.WriteFile(*jsonOut, b, 0o644); err != nil {
			log.Fatal(err)
		}
	}
}

func load(ctx context.Context, url string) error {
	c, err := pgx.Connect(ctx, url)
	if err != nil {
		return err
	}
	defer c.Close(ctx)
	for _, s := range schema {
		if _, err := c.Exec(ctx, s); err != nil {
			return fmt.Errorf("%s: %w", s, err)
		}
	}
	r := rand.New(rand.NewSource(*seed))
	start := time.Now()
	// multi-row inserts in chunks
	ins := func(c *pgx.Conn, table string, cols int, rows [][]any) error {
		const chunk = 200
		for i := 0; i < len(rows); i += chunk {
			end := min(i+chunk, len(rows))
			var sb strings.Builder
			fmt.Fprintf(&sb, "INSERT INTO %s VALUES ", table)
			var args []any
			for j, row := range rows[i:end] {
				if j > 0 {
					sb.WriteString(",")
				}
				sb.WriteString("(")
				for k := range cols {
					if k > 0 {
						sb.WriteString(",")
					}
					args = append(args, row[k])
					fmt.Fprintf(&sb, "$%d", len(args))
				}
				sb.WriteString(")")
			}
			if err := retry(ctx, func() error { _, err := c.Exec(ctx, sb.String(), args...); return err }); err != nil {
				return fmt.Errorf("load %s: %w", table, err)
			}
		}
		return nil
	}
	var rows [][]any
	for i := 1; i <= *items; i++ {
		rows = append(rows, []any{i, fmt.Sprintf("item-%d", i), 1 + r.Float64()*99})
	}
	if err := ins(c, "item", 3, rows); err != nil {
		return err
	}
	// warehouses load in parallel, one connection each
	errs := make(chan error, *warehouses)
	for w := 1; w <= *warehouses; w++ {
		go func(w int) { errs <- loadWarehouse(ctx, url, ins, w, start) }(w)
	}
	for w := 1; w <= *warehouses; w++ {
		if err := <-errs; err != nil {
			return err
		}
	}
	return nil
}

func loadWarehouse(ctx context.Context, url string, ins func(*pgx.Conn, string, int, [][]any) error, w int, start time.Time) error {
	c, err := pgx.Connect(ctx, url)
	if err != nil {
		return err
	}
	defer c.Close(ctx)
	r := rand.New(rand.NewSource(*seed + int64(w)))
	var rows [][]any
	{
		if err := ins(c, "warehouse", 4, [][]any{{w, fmt.Sprintf("wh-%d", w), r.Float64() * 0.2, 300000.0}}); err != nil {
			return err
		}
		rows = rows[:0]
		for i := 1; i <= *items; i++ {
			rows = append(rows, []any{w, i, 10 + r.Intn(91), 0, 0})
		}
		if err := ins(c, "stock", 5, rows); err != nil {
			return err
		}
		rows = rows[:0]
		for d := 1; d <= districts; d++ {
			rows = append(rows, []any{w, d, fmt.Sprintf("d-%d", d), r.Float64() * 0.2, 30000.0, 1})
		}
		if err := ins(c, "district", 6, rows); err != nil {
			return err
		}
		rows = rows[:0]
		for d := 1; d <= districts; d++ {
			for cid := 1; cid <= *custPerD; cid++ {
				rows = append(rows, []any{w, d, cid, lastName(r.Intn(1000)), fmt.Sprintf("first-%d", cid), -10.0, 10.0, 1, 0, r.Float64() * 0.5})
			}
		}
		if err := ins(c, "customer", 10, rows); err != nil {
			return err
		}
		log.Printf("loaded warehouse %d (%v)", w, time.Since(start).Round(time.Millisecond))
	}
	return nil
}

// ---- workload ----

type txType int

const (
	newOrder txType = iota
	payment
	orderStatus
	delivery
	stockLevel
	numTx
)

var txNames = [numTx]string{"newOrder", "payment", "orderStatus", "delivery", "stockLevel"}

func pick(r *rand.Rand) txType {
	switch x := r.Intn(100); {
	case x < 45:
		return newOrder
	case x < 88:
		return payment
	case x < 92:
		return orderStatus
	case x < 96:
		return delivery
	default:
		return stockLevel
	}
}

type stats struct {
	mu      sync.Mutex
	lat     [numTx][]time.Duration
	ok      [numTx]int64
	errs    [numTx]int64
	retries atomic.Int64
	perSec  atomic.Int64 // committed txns since the last timeline tick
}

func run(ctx context.Context, us []string) *Result {
	st := &stats{}
	var measuring atomic.Bool
	deadline := time.Now().Add(*warmup + *duration)
	time.AfterFunc(*warmup, func() { measuring.Store(true) })
	if *timeline != "" {
		f, err := os.Create(*timeline)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Fprintln(f, "unix_time,txn_per_sec")
		go func() {
			tk := time.NewTicker(time.Second)
			defer tk.Stop()
			for now := range tk.C {
				fmt.Fprintf(f, "%.3f,%d\n", float64(now.UnixNano())/1e9, st.perSec.Swap(0))
				if now.After(deadline) {
					f.Close()
					return
				}
			}
		}()
	}
	var wg sync.WaitGroup
	for i := 0; i < *conns; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ui := i % len(us)
			var c *pgx.Conn
			connect := func() bool {
				for time.Now().Before(deadline) {
					cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
					var err error
					c, err = pgx.Connect(cctx, us[ui])
					cancel()
					if err == nil {
						return true
					}
					ui = (ui + 1) % len(us) // node down: fail over to the next one
					time.Sleep(100 * time.Millisecond)
				}
				return false
			}
			if !connect() {
				return
			}
			defer func() { c.Close(context.Background()) }()
			r := rand.New(rand.NewSource(*seed + int64(i)*7919))
			w := 1 + i%*warehouses // home warehouse
			for time.Now().Before(deadline) {
				t := pick(r)
				t0 := time.Now()
				tctx, cancel := context.WithTimeout(ctx, 10*time.Second)
				err := retryCount(tctx, st, func() error { return doTx(tctx, c, r, t, w) })
				cancel()
				d := time.Since(t0)
				if err == nil {
					st.perSec.Add(1)
				}
				if err != nil && (c.IsClosed() || tctx.Err() != nil) {
					c.Close(context.Background())
					ui = (ui + 1) % len(us)
					if !connect() {
						return
					}
				}
				if !measuring.Load() {
					continue
				}
				st.mu.Lock()
				if err != nil {
					st.errs[t]++
					if st.errs[t] <= 3 {
						log.Printf("%s: %v", txNames[t], err)
					}
				} else {
					st.ok[t]++
					st.lat[t] = append(st.lat[t], d)
				}
				st.mu.Unlock()
			}
		}(i)
	}
	wg.Wait()
	return st.result(*duration)
}

func isRetry(err error) bool {
	var pe *pgconn.PgError
	return errors.As(err, &pe) && (pe.Code == "40001" || pe.Code == "40P01")
}

func retry(ctx context.Context, f func() error) error { return retryCount(ctx, nil, f) }

func retryCount(ctx context.Context, st *stats, f func() error) error {
	var err error
	for attempt := 0; attempt < 20; attempt++ {
		if err = f(); err == nil || !isRetry(err) {
			return err
		}
		if st != nil {
			st.retries.Add(1)
		}
		time.Sleep(time.Duration(1+rand.Intn(1<<min(attempt, 6))) * time.Millisecond)
	}
	return err
}

func inTx(ctx context.Context, c *pgx.Conn, f func(pgx.Tx) error) error {
	tx, err := c.Begin(ctx)
	if err != nil {
		return err
	}
	if err := f(tx); err != nil {
		_ = tx.Rollback(ctx)
		return err
	}
	return tx.Commit(ctx)
}

var errRollback = errors.New("intended rollback")

func doTx(ctx context.Context, c *pgx.Conn, r *rand.Rand, t txType, w int) error {
	d := 1 + r.Intn(districts)
	cid := 1 + r.Intn(*custPerD)
	switch t {
	case newOrder:
		n := 5 + r.Intn(11)
		itemIDs := make([]int, n)
		for i := range itemIDs {
			itemIDs[i] = 1 + r.Intn(*items)
		}
		sort.Ints(itemIDs) // fixed lock order
		supply := make([]int, n)
		for i := range supply {
			supply[i] = w
			if *warehouses > 1 && r.Intn(100) == 0 { // 1% remote
				supply[i] = 1 + r.Intn(*warehouses)
			}
		}
		rollback := r.Intn(100) == 0 // 1% invalid item -> rollback
		err := inTx(ctx, c, func(tx pgx.Tx) error {
			var wtax, dtax, disc float64
			var oid int
			if err := tx.QueryRow(ctx, `SELECT w_tax FROM warehouse WHERE w_id = $1`, w).Scan(&wtax); err != nil {
				return err
			}
			if err := tx.QueryRow(ctx, `UPDATE district SET d_next_o_id = d_next_o_id + 1 WHERE d_w_id = $1 AND d_id = $2 RETURNING d_tax, d_next_o_id - 1`, w, d).Scan(&dtax, &oid); err != nil {
				return err
			}
			if err := tx.QueryRow(ctx, `SELECT c_discount FROM customer WHERE c_w_id = $1 AND c_d_id = $2 AND c_id = $3`, w, d, cid).Scan(&disc); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO orders VALUES ($1,$2,$3,$4,now(),NULL,$5)`, w, d, oid, cid, n); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO new_order VALUES ($1,$2,$3)`, w, d, oid); err != nil {
				return err
			}
			for i, iid := range itemIDs {
				if rollback && i == n-1 {
					return errRollback
				}
				var price float64
				if err := tx.QueryRow(ctx, `SELECT i_price FROM item WHERE i_id = $1`, iid).Scan(&price); err != nil {
					return err
				}
				qty := 1 + r.Intn(10)
				if _, err := tx.Exec(ctx, `UPDATE stock SET s_quantity = CASE WHEN s_quantity >= $1 + 10 THEN s_quantity - $1 ELSE s_quantity - $1 + 91 END, s_ytd = s_ytd + $1, s_order_cnt = s_order_cnt + 1 WHERE s_w_id = $2 AND s_i_id = $3`, qty, supply[i], iid); err != nil {
					return err
				}
				amt := float64(qty) * price * (1 + wtax + dtax) * (1 - disc)
				if _, err := tx.Exec(ctx, `INSERT INTO order_line VALUES ($1,$2,$3,$4,$5,$6,$7,$8,NULL)`, w, d, oid, i+1, iid, supply[i], qty, amt); err != nil {
					return err
				}
			}
			return nil
		})
		if errors.Is(err, errRollback) {
			return nil
		}
		return err
	case payment:
		amt := 1 + r.Float64()*4999
		byName := r.Intn(100) < 60
		last := lastName(r.Intn(1000))
		return inTx(ctx, c, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `UPDATE warehouse SET w_ytd = w_ytd + $1 WHERE w_id = $2`, amt, w); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `UPDATE district SET d_ytd = d_ytd + $1 WHERE d_w_id = $2 AND d_id = $3`, amt, w, d); err != nil {
				return err
			}
			id := cid
			if byName {
				rows, err := tx.Query(ctx, `SELECT c_id FROM customer WHERE c_w_id = $1 AND c_d_id = $2 AND c_last = $3 ORDER BY c_first`, w, d, last)
				if err != nil {
					return err
				}
				ids, err := pgx.CollectRows(rows, pgx.RowTo[int32])
				if err != nil {
					return err
				}
				if len(ids) > 0 {
					id = int(ids[len(ids)/2])
				}
			}
			_, err := tx.Exec(ctx, `UPDATE customer SET c_balance = c_balance - $1, c_ytd_payment = c_ytd_payment + $1, c_payment_cnt = c_payment_cnt + 1 WHERE c_w_id = $2 AND c_d_id = $3 AND c_id = $4`, amt, w, d, id)
			return err
		})
	case orderStatus:
		return inTx(ctx, c, func(tx pgx.Tx) error {
			var bal float64
			if err := tx.QueryRow(ctx, `SELECT c_balance FROM customer WHERE c_w_id = $1 AND c_d_id = $2 AND c_id = $3`, w, d, cid).Scan(&bal); err != nil {
				return err
			}
			var oid int
			err := tx.QueryRow(ctx, `SELECT o_id FROM orders WHERE o_w_id = $1 AND o_d_id = $2 AND o_c_id = $3 ORDER BY o_id DESC LIMIT 1`, w, d, cid).Scan(&oid)
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			} else if err != nil {
				return err
			}
			rows, err := tx.Query(ctx, `SELECT ol_i_id, ol_quantity, ol_amount FROM order_line WHERE ol_w_id = $1 AND ol_d_id = $2 AND ol_o_id = $3`, w, d, oid)
			if err != nil {
				return err
			}
			rows.Close()
			return rows.Err()
		})
	case delivery:
		carrier := 1 + r.Intn(10)
		return inTx(ctx, c, func(tx pgx.Tx) error {
			for dd := 1; dd <= districts; dd++ {
				var oid int
				err := tx.QueryRow(ctx, `SELECT no_o_id FROM new_order WHERE no_w_id = $1 AND no_d_id = $2 ORDER BY no_o_id LIMIT 1`, w, dd).Scan(&oid)
				if errors.Is(err, pgx.ErrNoRows) {
					continue
				} else if err != nil {
					return err
				}
				if _, err := tx.Exec(ctx, `DELETE FROM new_order WHERE no_w_id = $1 AND no_d_id = $2 AND no_o_id = $3`, w, dd, oid); err != nil {
					return err
				}
				var ocid int
				if err := tx.QueryRow(ctx, `UPDATE orders SET o_carrier_id = $1 WHERE o_w_id = $2 AND o_d_id = $3 AND o_id = $4 RETURNING o_c_id`, carrier, w, dd, oid).Scan(&ocid); err != nil {
					return err
				}
				var total float64
				if err := tx.QueryRow(ctx, `SELECT COALESCE(SUM(ol_amount), 0) FROM order_line WHERE ol_w_id = $1 AND ol_d_id = $2 AND ol_o_id = $3`, w, dd, oid).Scan(&total); err != nil {
					return err
				}
				if _, err := tx.Exec(ctx, `UPDATE order_line SET ol_delivery_d = now() WHERE ol_w_id = $1 AND ol_d_id = $2 AND ol_o_id = $3`, w, dd, oid); err != nil {
					return err
				}
				if _, err := tx.Exec(ctx, `UPDATE customer SET c_balance = c_balance + $1, c_delivery_cnt = c_delivery_cnt + 1 WHERE c_w_id = $2 AND c_d_id = $3 AND c_id = $4`, total, w, dd, ocid); err != nil {
					return err
				}
			}
			return nil
		})
	case stockLevel:
		threshold := 10 + r.Intn(11)
		return inTx(ctx, c, func(tx pgx.Tx) error {
			var next int
			if err := tx.QueryRow(ctx, `SELECT d_next_o_id FROM district WHERE d_w_id = $1 AND d_id = $2`, w, d).Scan(&next); err != nil {
				return err
			}
			var n int64
			return tx.QueryRow(ctx, `SELECT COUNT(DISTINCT s.s_i_id) FROM order_line ol JOIN stock s ON s.s_w_id = ol.ol_w_id AND s.s_i_id = ol.ol_i_id
				WHERE ol.ol_w_id = $1 AND ol.ol_d_id = $2 AND ol.ol_o_id >= $3 AND ol.ol_o_id < $4 AND s.s_quantity < $5`, w, d, next-20, next, threshold).Scan(&n)
		})
	}
	return nil
}

// ---- results ----

type TxStats struct {
	Name   string  `json:"name"`
	OK     int64   `json:"ok"`
	Errors int64   `json:"errors"`
	P50ms  float64 `json:"p50_ms"`
	P95ms  float64 `json:"p95_ms"`
	P99ms  float64 `json:"p99_ms"`
	MaxMs  float64 `json:"max_ms"`
}

type Result struct {
	Warehouses int       `json:"warehouses"`
	Conns      int       `json:"conns"`
	Nodes      int       `json:"nodes"`
	Seconds    float64   `json:"seconds"`
	TxnPerSec  float64   `json:"txn_per_sec"`
	TpmC       float64   `json:"tpmC"` // new-order txns per minute
	P99ms      float64   `json:"p99_ms_all"`
	Retries    int64     `json:"retries"`
	Tx         []TxStats `json:"tx"`
}

func pct(ds []time.Duration, p float64) float64 {
	if len(ds) == 0 {
		return 0
	}
	i := int(p * float64(len(ds)-1))
	return float64(ds[i]) / 1e6
}

func (st *stats) result(d time.Duration) *Result {
	res := &Result{Warehouses: *warehouses, Conns: *conns, Nodes: len(strings.Split(*urls, ",")), Seconds: d.Seconds(), Retries: st.retries.Load()}
	var all []time.Duration
	var total int64
	for t := txType(0); t < numTx; t++ {
		ds := st.lat[t]
		sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] })
		all = append(all, ds...)
		total += st.ok[t]
		res.Tx = append(res.Tx, TxStats{Name: txNames[t], OK: st.ok[t], Errors: st.errs[t],
			P50ms: pct(ds, .5), P95ms: pct(ds, .95), P99ms: pct(ds, .99), MaxMs: pct(ds, 1)})
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	res.TxnPerSec = float64(total) / d.Seconds()
	res.TpmC = float64(st.ok[newOrder]) / d.Minutes()
	res.P99ms = pct(all, .99)
	return res
}

func (r *Result) print() {
	fmt.Printf("TPC-C-like: %d warehouses, %d conns, %d node URL(s), %.0fs\n", r.Warehouses, r.Conns, r.Nodes, r.Seconds)
	fmt.Printf("  throughput %.1f txn/s, tpmC %.0f, p99 %.1f ms, retries %d\n", r.TxnPerSec, r.TpmC, r.P99ms, r.Retries)
	fmt.Printf("  %-12s %8s %6s %8s %8s %8s %8s\n", "tx", "ok", "err", "p50ms", "p95ms", "p99ms", "maxms")
	for _, t := range r.Tx {
		fmt.Printf("  %-12s %8d %6d %8.1f %8.1f %8.1f %8.1f\n", t.Name, t.OK, t.Errors, t.P50ms, t.P95ms, t.P99ms, t.MaxMs)
	}
}
