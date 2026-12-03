// Command sqlshell runs SQL statements against a Postgres-wire server
// and prints rows plus timing. Statements come from -e (';'-separated)
// or stdin, one per line.
//
//	sqlshell -url postgres://root@127.0.0.1:26257/defaultdb -e "EXPLAIN SELECT ...; SELECT 1"
package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

func main() {
	url := flag.String("url", "postgres://root@127.0.0.1:26257/defaultdb?sslmode=disable", "server URL")
	e := flag.String("e", "", "statements to run, ';'-separated")
	flag.Parse()
	ctx := context.Background()
	c, err := pgx.Connect(ctx, *url)
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close(ctx)
	var stmts []string
	if *e != "" {
		stmts = strings.Split(*e, ";")
	} else {
		sc := bufio.NewScanner(os.Stdin)
		for sc.Scan() {
			stmts = append(stmts, sc.Text())
		}
	}
	for _, s := range stmts {
		if s = strings.TrimSpace(s); s == "" {
			continue
		}
		t0 := time.Now()
		rows, err := c.Query(ctx, s, pgx.QueryExecModeSimpleProtocol)
		if err != nil {
			fmt.Printf("ERROR: %v\n", err)
			continue
		}
		n := 0
		for rows.Next() {
			vals, _ := rows.Values()
			strs := make([]string, len(vals))
			for i, v := range vals {
				strs[i] = fmt.Sprint(v)
			}
			fmt.Println(strings.Join(strs, " | "))
			n++
		}
		if err := rows.Err(); err != nil {
			fmt.Printf("ERROR: %v\n", err)
		}
		fmt.Printf("-- %s, %d rows, %v\n", rows.CommandTag(), n, time.Since(t0).Round(time.Microsecond))
	}
}
