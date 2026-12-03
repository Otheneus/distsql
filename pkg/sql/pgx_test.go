package sql_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/Otheneus/distsql/pkg/kv/kvapi"
	"github.com/Otheneus/distsql/pkg/pgwire"
	"github.com/Otheneus/distsql/pkg/sql"
)

var tpccSchema = []string{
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

func startNode(t *testing.T, db kvapi.DB, node int) string {
	srv := sql.NewServer(db, sql.Options{NodeID: node, LeaseRefresh: 5 * time.Millisecond})
	pg := pgwire.NewServer(srv, pgwire.Config{})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go pg.Serve(ln)
	t.Cleanup(func() { pg.Close(); srv.Close() })
	return fmt.Sprintf("postgres://root@%s/defaultdb?sslmode=disable", ln.Addr())
}

func retryable(err error) bool {
	var pe *pgconn.PgError
	return errors.As(err, &pe) && pe.Code == "40001"
}

// inTx runs f in an explicit transaction, retrying on 40001.
func inTx(ctx context.Context, c *pgx.Conn, retries *int, f func(pgx.Tx) error) error {
	for {
		tx, err := c.Begin(ctx)
		if err != nil {
			return err
		}
		if err = f(tx); err == nil {
			err = tx.Commit(ctx)
		} else {
			_ = tx.Rollback(ctx)
		}
		if err == nil || !retryable(err) {
			return err
		}
		*retries++
	}
}

func TestPgxTPCC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	db := kvapi.NewMemDB()
	urls := []string{startNode(t, db, 1), startNode(t, db, 2)}
	c, err := pgx.Connect(ctx, urls[0])
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := c.Exec(ctx, q, args...); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for _, s := range tpccSchema {
		exec(s)
	}
	const W, D, C, I = 1, 2, 30, 50
	exec(`INSERT INTO warehouse VALUES ($1, 'w', 0.1, 0)`, W)
	for d := 1; d <= D; d++ {
		exec(`INSERT INTO district VALUES ($1,$2,'d',0.05,0,1)`, W, d)
		for cid := 1; cid <= C; cid++ {
			exec(`INSERT INTO customer VALUES ($1,$2,$3,$4,$5,0,0,0,0,0.1)`, W, d, cid, fmt.Sprintf("last%d", cid%5), fmt.Sprintf("first%02d", cid))
		}
	}
	for i := 1; i <= I; i++ {
		exec(`INSERT INTO item VALUES ($1,$2,$3)`, i, fmt.Sprintf("item%d", i), float64(i))
		exec(`INSERT INTO stock VALUES ($1,$2,$3,0,0)`, W, i, 20+i%60)
	}
	for _, tb := range []string{"warehouse", "district", "customer", "item", "stock"} {
		exec("ANALYZE " + tb)
	}

	// New-order transactions from several connections on both nodes; the
	// district row is a hot spot, so snapshot-isolation write conflicts
	// surface as 40001 and are retried by the client.
	const workers, perWorker = 4, 15
	var wg sync.WaitGroup
	var mu sync.Mutex
	totalRetries := 0
	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			conn, err := pgx.Connect(ctx, urls[w%len(urls)])
			if err != nil {
				errs <- err
				return
			}
			defer conn.Close(ctx)
			retries := 0
			for n := 0; n < perWorker; n++ {
				d, cid := 1+(w+n)%D, 1+(w*7+n)%C
				err := inTx(ctx, conn, &retries, func(tx pgx.Tx) error {
					var wtax, dtax, disc float64
					var oid int
					if err := tx.QueryRow(ctx, `SELECT w_tax FROM warehouse WHERE w_id = $1`, W).Scan(&wtax); err != nil {
						return err
					}
					if err := tx.QueryRow(ctx, `UPDATE district SET d_next_o_id = d_next_o_id + 1 WHERE d_w_id = $1 AND d_id = $2 RETURNING d_tax, d_next_o_id - 1`, W, d).Scan(&dtax, &oid); err != nil {
						return err
					}
					if err := tx.QueryRow(ctx, `SELECT c_discount FROM customer WHERE c_w_id = $1 AND c_d_id = $2 AND c_id = $3`, W, d, cid).Scan(&disc); err != nil {
						return err
					}
					if _, err := tx.Exec(ctx, `INSERT INTO orders VALUES ($1,$2,$3,$4,now(),NULL,$5)`, W, d, oid, cid, 3); err != nil {
						return err
					}
					if _, err := tx.Exec(ctx, `INSERT INTO new_order VALUES ($1,$2,$3)`, W, d, oid); err != nil {
						return err
					}
					for i := 0; i < 3; i++ {
						iid, qty := 1+(w*11+n*3+i*17)%I, 1+i
						var price float64
						if err := tx.QueryRow(ctx, `SELECT i_price FROM item WHERE i_id = $1`, iid).Scan(&price); err != nil {
							return err
						}
						if _, err := tx.Exec(ctx, `UPDATE stock SET s_quantity = CASE WHEN s_quantity >= $1 + 10 THEN s_quantity - $1 ELSE s_quantity - $1 + 91 END, s_ytd = s_ytd + $1, s_order_cnt = s_order_cnt + 1 WHERE s_w_id = $2 AND s_i_id = $3`, qty, W, iid); err != nil {
							return err
						}
						amt := float64(qty) * price * (1 + wtax + dtax) * (1 - disc)
						if _, err := tx.Exec(ctx, `INSERT INTO order_line VALUES ($1,$2,$3,$4,$5,$6,$7,$8,NULL)`, W, d, oid, i+1, iid, W, qty, amt); err != nil {
							return err
						}
					}
					return nil
				})
				if err != nil {
					errs <- fmt.Errorf("worker %d: %w", w, err)
					return
				}
			}
			mu.Lock()
			totalRetries += retries
			mu.Unlock()
		}(w)
	}
	wg.Wait()
	select {
	case err := <-errs:
		t.Fatal(err)
	default:
	}
	t.Logf("new-order: %d txns, %d client retries (40001)", workers*perWorker, totalRetries)

	one := func(q string, args ...any) (v int64) {
		t.Helper()
		if err := c.QueryRow(ctx, q, args...).Scan(&v); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return v
	}
	// Consistency: every order id handed out exactly once per district.
	orders := one(`SELECT count(*) FROM orders`)
	if orders != workers*perWorker {
		t.Errorf("orders = %d, want %d", orders, workers*perWorker)
	}
	if got := one(`SELECT sum(d_next_o_id - 1) FROM district`); got != orders {
		t.Errorf("sum(d_next_o_id-1) = %d, want %d", got, orders)
	}
	if got := one(`SELECT count(*) FROM (SELECT DISTINCT o_w_id, o_d_id, o_id FROM orders) AS x`); got != orders {
		t.Errorf("distinct order ids = %d, want %d", got, orders)
	}
	if got := one(`SELECT count(*) FROM order_line`); got != orders*3 {
		t.Errorf("order lines = %d, want %d", got, orders*3)
	}
	if got := one(`SELECT sum(s_order_cnt) FROM stock`); got != orders*3 {
		t.Errorf("sum(s_order_cnt) = %d, want %d", got, orders*3)
	}
	// join + aggregate + order by/limit across tables
	rows, err := c.Query(ctx, `SELECT o.o_d_id, count(*) AS n, sum(ol.ol_amount) FROM orders o
		JOIN order_line ol ON ol.ol_w_id = o.o_w_id AND ol.ol_d_id = o.o_d_id AND ol.ol_o_id = o.o_id
		GROUP BY o.o_d_id ORDER BY n DESC, o.o_d_id LIMIT 5`)
	if err != nil {
		t.Fatal(err)
	}
	lines := int64(0)
	for rows.Next() {
		var d int32
		var n int64
		var amt float64
		if err := rows.Scan(&d, &n, &amt); err != nil {
			t.Fatal(err)
		}
		if amt <= 0 {
			t.Errorf("district %d: amount %v", d, amt)
		}
		lines += n
	}
	if rows.Err() != nil || lines != orders*3 {
		t.Errorf("join/group result: lines=%d err=%v", lines, rows.Err())
	}

	// Remaining bench transactions (payment, order-status, delivery, stock-level).
	retries := 0
	err = inTx(ctx, c, &retries, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `UPDATE warehouse SET w_ytd = w_ytd + $1 WHERE w_id = $2`, 12.5, W); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE district SET d_ytd = d_ytd + $1 WHERE d_w_id = $2 AND d_id = $3`, 12.5, W, 1); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT c_id FROM customer WHERE c_w_id = $1 AND c_d_id = $2 AND c_last = $3 ORDER BY c_first`, W, 1, "last3")
		if err != nil {
			return err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[int32])
		if err != nil {
			return err
		}
		if len(ids) != C/5 || ids[0] != 3 || ids[1] != 8 {
			return fmt.Errorf("customers by name = %v", ids)
		}
		_, err = tx.Exec(ctx, `UPDATE customer SET c_balance = c_balance - $1, c_ytd_payment = c_ytd_payment + $1, c_payment_cnt = c_payment_cnt + 1 WHERE c_w_id = $2 AND c_d_id = $3 AND c_id = $4`, 12.5, W, 1, ids[len(ids)/2])
		return err
	})
	if err != nil {
		t.Fatal("payment:", err)
	}
	err = inTx(ctx, c, &retries, func(tx pgx.Tx) error {
		var oid, ocid int
		var total float64
		if err := tx.QueryRow(ctx, `SELECT no_o_id FROM new_order WHERE no_w_id = $1 AND no_d_id = $2 ORDER BY no_o_id LIMIT 1`, W, 1).Scan(&oid); err != nil {
			return err
		}
		if oid != 1 {
			return fmt.Errorf("oldest new_order = %d", oid)
		}
		if _, err := tx.Exec(ctx, `DELETE FROM new_order WHERE no_w_id = $1 AND no_d_id = $2 AND no_o_id = $3`, W, 1, oid); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `UPDATE orders SET o_carrier_id = $1 WHERE o_w_id = $2 AND o_d_id = $3 AND o_id = $4 RETURNING o_c_id`, 5, W, 1, oid).Scan(&ocid); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `SELECT COALESCE(SUM(ol_amount), 0) FROM order_line WHERE ol_w_id = $1 AND ol_d_id = $2 AND ol_o_id = $3`, W, 1, oid).Scan(&total); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE order_line SET ol_delivery_d = now() WHERE ol_w_id = $1 AND ol_d_id = $2 AND ol_o_id = $3`, W, 1, oid); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE customer SET c_balance = c_balance + $1, c_delivery_cnt = c_delivery_cnt + 1 WHERE c_w_id = $2 AND c_d_id = $3 AND c_id = $4`, total, W, 1, ocid)
		if err != nil {
			return err
		}
		var last int
		if err := tx.QueryRow(ctx, `SELECT o_id FROM orders WHERE o_w_id = $1 AND o_d_id = $2 AND o_c_id = $3 ORDER BY o_id DESC LIMIT 1`, W, 1, ocid).Scan(&last); err != nil {
			return err
		}
		var next, n int
		if err := tx.QueryRow(ctx, `SELECT d_next_o_id FROM district WHERE d_w_id = $1 AND d_id = $2`, W, 1).Scan(&next); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT COUNT(DISTINCT s.s_i_id) FROM order_line ol JOIN stock s ON s.s_w_id = ol.ol_w_id AND s.s_i_id = ol.ol_i_id
			WHERE ol.ol_w_id = $1 AND ol.ol_d_id = $2 AND ol.ol_o_id >= $3 AND ol.ol_o_id < $4 AND s.s_quantity < $5`, W, 1, next-20, next, 1000).Scan(&n)
	})
	if err != nil {
		t.Fatal("delivery/stock-level:", err)
	}

	// Errors carry SQLSTATEs; a failed txn block rejects statements (25P02).
	_, err = c.Exec(ctx, `INSERT INTO warehouse VALUES (1, 'dup', 0, 0)`)
	var pe *pgconn.PgError
	if !errors.As(err, &pe) || pe.Code != "23505" {
		t.Errorf("duplicate insert: %v", err)
	}
	tx, _ := c.Begin(ctx)
	_, _ = tx.Exec(ctx, `SELECT 1/0`)
	if _, err = tx.Exec(ctx, `SELECT 1`); !errors.As(err, &pe) || pe.Code != "25P02" {
		t.Errorf("statement in failed txn: %v", err)
	}
	_ = tx.Rollback(ctx)

	// Lost-update check: explicit read-modify-write txns on one row from two
	// nodes; with first-committer-wins + client retries no increment is lost.
	exec(`CREATE TABLE counter (id INT PRIMARY KEY, n INT)`)
	exec(`INSERT INTO counter VALUES (1, 0)`)
	const incs = 20
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			conn, err := pgx.Connect(ctx, urls[w%len(urls)])
			if err != nil {
				errs <- err
				return
			}
			defer conn.Close(ctx)
			r := 0
			for i := 0; i < incs; i++ {
				err := inTx(ctx, conn, &r, func(tx pgx.Tx) error {
					var n int
					if err := tx.QueryRow(ctx, `SELECT n FROM counter WHERE id = 1`).Scan(&n); err != nil {
						return err
					}
					_, err := tx.Exec(ctx, `UPDATE counter SET n = $1 WHERE id = 1`, n+1)
					return err
				})
				if err != nil {
					errs <- err
					return
				}
			}
			mu.Lock()
			totalRetries += r
			mu.Unlock()
		}(w)
	}
	wg.Wait()
	select {
	case err := <-errs:
		t.Fatal(err)
	default:
	}
	if got := one(`SELECT n FROM counter WHERE id = 1`); got != 4*incs {
		t.Errorf("counter = %d, want %d (lost updates)", got, 4*incs)
	}
	t.Logf("total client retries: %d", totalRetries)
}
