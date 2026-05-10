package TestIssues

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"testing"
	"time"

	go_ora "github.com/sijms/go-ora/v3"
)

// TestIssueORA03146 covers the bare-NUMBER second-fetch wire bug.
//
// Pre-fix, queries that project a floating-scale NUMBER (Precision=38,
// Scale=0xFF — e.g. SELECT 1, SELECT 1+2, SELECT (1)) and span more than
// one fetch batch failed on the second fetch RPC with ORA-03146
// ("invalid buffer length for TTC field") or, for some scan
// destinations, ORA-03138 (the listener killed the connection). The fix
// skips the prefetch-recalc when any projected column has that shape.
func TestIssueORA03146(t *testing.T) {
	db, err := getDB()
	if err != nil {
		t.Error(err)
		return
	}
	defer func() { _ = db.Close() }()

	pingCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		t.Log(err)
		return
	}

	const (
		tbl       = "BUG_ORA_03146"
		totalRows = 200
	)

	_ = execCmd(db, fmt.Sprintf("DROP TABLE %s PURGE", tbl))
	if err := execCmd(db, fmt.Sprintf(`CREATE TABLE %s (n NUMBER(10,0), s VARCHAR2(45))`, tbl)); err != nil {
		t.Errorf("create table: %v", err)
		return
	}
	defer func() { _ = execCmd(db, fmt.Sprintf("DROP TABLE %s PURGE", tbl)) }()

	if err := execCmd(db, fmt.Sprintf(
		`INSERT INTO %s SELECT LEVEL, 'name'||LEVEL FROM DUAL CONNECT BY LEVEL <= %d`,
		tbl, totalRows)); err != nil {
		t.Errorf("insert: %v", err)
		return
	}
	if _, err := db.Exec("COMMIT"); err != nil {
		t.Errorf("commit: %v", err)
		return
	}

	dbWithPrefetch := func(t *testing.T, prefetch int) *sql.DB {
		t.Helper()
		opts := make(map[string]string, len(urlOptions)+1)
		for k, v := range urlOptions {
			opts[k] = v
		}
		opts["PREFETCH_ROWS"] = strconv.Itoa(prefetch)
		url := go_ora.BuildUrl(server, port, service, username, password, opts)
		d, err := sql.Open("oracle", url)
		if err != nil {
			t.Fatalf("sql.Open: %v", err)
		}
		return d
	}

	scanAllInt64 := func(t *testing.T, db *sql.DB, query string) int {
		t.Helper()
		rows, err := db.Query(query)
		if err != nil {
			t.Fatalf("query: %v", err)
		}
		defer rows.Close()
		n := 0
		for rows.Next() {
			var v sql.NullInt64
			if err := rows.Scan(&v); err != nil {
				t.Fatalf("scan after %d rows: %v", n, err)
			}
			n++
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err after %d rows: %v", n, err)
		}
		return n
	}

	// Primary case: 200 rows, bare-NUMBER projection, default prefetch.
	// Pre-fix: ORA-03146 after 25 rows. Post-fix: 200 rows.
	t.Run("BareNumber_DefaultPrefetch_200Rows", func(t *testing.T) {
		if n := scanAllInt64(t, db, fmt.Sprintf(`SELECT 1 AS "x" FROM %s`, tbl)); n != totalRows {
			t.Fatalf("got %d rows, want %d", n, totalRows)
		}
	})

	// Smallest case that crosses the 25-row prefetch boundary.
	t.Run("BareNumber_DefaultPrefetch_26Rows", func(t *testing.T) {
		if n := scanAllInt64(t, db, fmt.Sprintf(`SELECT 1 AS "x" FROM %s WHERE n <= 26`, tbl)); n != 26 {
			t.Fatalf("got %d rows, want 26", n)
		}
	})

	// 25 rows: never crosses the boundary; sanity floor (passes pre- and post-fix).
	t.Run("BareNumber_DefaultPrefetch_25Rows", func(t *testing.T) {
		if n := scanAllInt64(t, db, fmt.Sprintf(`SELECT 1 AS "x" FROM %s WHERE n <= 25`, tbl)); n != 25 {
			t.Fatalf("got %d rows, want 25", n)
		}
	})

	// All projections that produce a floating-scale NUMBER column.
	t.Run("Projections_FloatingNumber", func(t *testing.T) {
		cases := []struct{ name, q string }{
			{"BareLiteral", fmt.Sprintf(`SELECT 1 FROM %s`, tbl)},
			{"AliasedLiteral", fmt.Sprintf(`SELECT 1 AS "x" FROM %s`, tbl)},
			{"Addition", fmt.Sprintf(`SELECT 1+2 FROM %s`, tbl)},
			{"Parens", fmt.Sprintf(`SELECT (1) FROM %s`, tbl)},
			{"NestedMath", fmt.Sprintf(`SELECT ((2+2)*3) FROM %s`, tbl)},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if n := scanAllInt64(t, db, tc.q); n != totalRows {
					t.Fatalf("got %d rows, want %d", n, totalRows)
				}
			})
		}
	})

	// No-regression: a non-NUMBER column inflates Σ MaxLen so the recalc
	// produces a different batch size; pre-fix this happened to mask the
	// bug, and the fix must keep this case working.
	t.Run("NoRegression_NumberWithVarchar", func(t *testing.T) {
		rows, err := db.Query(fmt.Sprintf(`SELECT s, 1 FROM %s`, tbl))
		if err != nil {
			t.Fatalf("query: %v", err)
		}
		defer rows.Close()
		n := 0
		for rows.Next() {
			var s sql.NullString
			var v sql.NullInt64
			if err := rows.Scan(&s, &v); err != nil {
				t.Fatalf("scan after %d rows: %v", n, err)
			}
			n++
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err after %d rows: %v", n, err)
		}
		if n != totalRows {
			t.Fatalf("got %d rows, want %d", n, totalRows)
		}
	})

	// No-regression: bounded NUMBER carries a stable MaxLen, so the recalc
	// fires correctly. Was passing pre-fix; must still pass.
	t.Run("NoRegression_BoundedNumber", func(t *testing.T) {
		if n := scanAllInt64(t, db, fmt.Sprintf(`SELECT CAST(1 AS NUMBER(10,0)) FROM %s`, tbl)); n != totalRows {
			t.Fatalf("got %d rows, want %d", n, totalRows)
		}
	})

	// No-regression: PREFETCH_ROWS != 25 bypasses the recalc block entirely.
	t.Run("NoRegression_HighPrefetch", func(t *testing.T) {
		dbHi := dbWithPrefetch(t, 1000)
		defer func() { _ = dbHi.Close() }()
		if n := scanAllInt64(t, dbHi, fmt.Sprintf(`SELECT 1 FROM %s`, tbl)); n != totalRows {
			t.Fatalf("got %d rows, want %d", n, totalRows)
		}
	})

	// Scan-destination matrix. Pre-fix, different destinations elicited
	// different server responses (ORA-03146 vs the connection-killing
	// ORA-03138). All must pass post-fix.
	t.Run("ScanDestinations", func(t *testing.T) {
		query := fmt.Sprintf(`SELECT 1 FROM %s`, tbl)

		runWith := func(t *testing.T, scan func(*sql.Rows) error) {
			t.Helper()
			rows, err := db.Query(query)
			if err != nil {
				t.Fatalf("query: %v", err)
			}
			defer rows.Close()
			n := 0
			for rows.Next() {
				if err := scan(rows); err != nil {
					t.Fatalf("scan after %d rows: %v", n, err)
				}
				n++
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("rows.Err after %d rows: %v", n, err)
			}
			if n != totalRows {
				t.Fatalf("got %d rows, want %d", n, totalRows)
			}
		}

		t.Run("int64", func(t *testing.T) {
			runWith(t, func(r *sql.Rows) error { var v int64; return r.Scan(&v) })
		})
		t.Run("NullInt64", func(t *testing.T) {
			runWith(t, func(r *sql.Rows) error { var v sql.NullInt64; return r.Scan(&v) })
		})
		// Pre-fix: ORA-03138 (hard connection kill).
		t.Run("NullFloat64", func(t *testing.T) {
			runWith(t, func(r *sql.Rows) error { var v sql.NullFloat64; return r.Scan(&v) })
		})
		t.Run("NullString", func(t *testing.T) {
			runWith(t, func(r *sql.Rows) error { var v sql.NullString; return r.Scan(&v) })
		})
		t.Run("Bytes", func(t *testing.T) {
			runWith(t, func(r *sql.Rows) error { var v []byte; return r.Scan(&v) })
		})
		t.Run("Any", func(t *testing.T) {
			runWith(t, func(r *sql.Rows) error { var v any; return r.Scan(&v) })
		})
	})
}
