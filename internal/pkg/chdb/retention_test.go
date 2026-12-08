package chdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func TestRetentionRules(t *testing.T) {
	retention := Retention{
		StoragePolicy: "hot_cold", ColdVolume: "cold", ColdAfterDays: 30, TradesDays: 180,
		TokenPriceRollupDays: 7, CandleCompactDays: 3,
		CandleDays:       map[time.Duration]int{5 * time.Minute: 90, time.Minute: 14, time.Hour: 0},
		RawTransfersDays: 20,
	}
	rules := map[string]string{}
	for _, ttl := range append(retention.EngineTTL(), retention.RawTTL()...) {
		rules[ttl.Table] = strings.Join(ttl.Rules, ", ")
	}
	want := map[string]string{
		"trades": "block_time + toIntervalDay(30) TO VOLUME 'cold', block_time + toIntervalDay(180)",
		"token_prices": "block_time + toIntervalDay(30) TO VOLUME 'cold', block_time + toIntervalDay(7) GROUP BY chain_id, token " +
			"SET block_time = argMax(block_time, price_version), price_usd = argMax(price_usd, price_version), " +
			"source = argMax(source, price_version), hops = argMax(hops, price_version), " +
			"liquidity_usd = argMax(liquidity_usd, price_version), expires_after = argMax(expires_after, price_version), " +
			"revision_height = argMax(revision_height, price_version), block_height = argMax(block_height, price_version), " +
			"price_version = max(price_version)",
		"candles": "open_time + toIntervalDay(30) TO VOLUME 'cold', open_time + toIntervalDay(3) " +
			"GROUP BY chain_id, subject, key, interval_seconds, open_time SET open = argMax(open, update_height), " +
			"high = argMax(high, update_height), low = argMax(low, update_height), close = argMax(close, update_height), " +
			"volume_base = argMax(volume_base, update_height), volume_usd = argMax(volume_usd, update_height), " +
			"trades = argMax(trades, update_height), update_height = max(update_height), " +
			"open_time + toIntervalDay(14) WHERE interval_seconds = 60, open_time + toIntervalDay(90) WHERE interval_seconds = 300",
		// Deleting sooner than the cold age leaves nothing to move.
		"raw_transfers":  "block_time + toIntervalDay(20)",
		"raw_trades":     "block_time + toIntervalDay(30) TO VOLUME 'cold'",
		"oracle_updates": "block_time + toIntervalDay(30) TO VOLUME 'cold'",
		"asset_facts":    "block_time + toIntervalDay(30) TO VOLUME 'cold'",
		"pool_facts":     "block_time + toIntervalDay(30) TO VOLUME 'cold'",
	}
	for table, rule := range want {
		if rules[table] != rule {
			t.Errorf("%s TTL =\n%s\nwant\n%s", table, rules[table], rule)
		}
	}
	for _, ttl := range (Retention{}).EngineTTL() {
		if len(ttl.Rules) != 0 {
			t.Fatalf("zero retention %s rules = %v", ttl.Table, ttl.Rules)
		}
	}
}

func TestColumnNeedsMaterialize(t *testing.T) {
	if columnNeedsMaterialize("") || columnNeedsMaterialize("ALIAS") || columnNeedsMaterialize("EPHEMERAL") {
		t.Fatal("a column without a stored default was selected for MATERIALIZE")
	}
	if !columnNeedsMaterialize("DEFAULT") || !columnNeedsMaterialize("MATERIALIZED") {
		t.Fatal("a defaulted column was not selected for MATERIALIZE")
	}
}

func TestRetentionValidate(t *testing.T) {
	invalid := map[string]Retention{
		"negative":            {TradesDays: -1},
		"negative candles":    {CandleDays: map[time.Duration]int{time.Minute: -1}},
		"fractional interval": {CandleDays: map[time.Duration]int{1500 * time.Millisecond: 1}},
		"policy without cold": {StoragePolicy: "hot_cold", ColdVolume: "cold"},
		"cold without policy": {ColdVolume: "cold", ColdAfterDays: 7},
		"quoted policy":       {StoragePolicy: "a'b", ColdVolume: "cold", ColdAfterDays: 7},
		"quoted volume":       {StoragePolicy: "hot_cold", ColdVolume: "a'b", ColdAfterDays: 7},
	}
	for name, retention := range invalid {
		if err := retention.Validate(); err == nil {
			t.Errorf("%s: Validate() error = nil", name)
		}
	}
	if err := (Retention{}).Validate(); err != nil {
		t.Fatalf("zero Validate() error = %v", err)
	}
}

type retentionRecorder struct {
	create string
	execs  []string
}

type retentionConnector struct{ recorder *retentionRecorder }

func (connector retentionConnector) Connect(context.Context) (driver.Conn, error) {
	return &retentionConn{recorder: connector.recorder}, nil
}

func (connector retentionConnector) Driver() driver.Driver { return retentionDriver{} }

type retentionDriver struct{}

func (retentionDriver) Open(string) (driver.Conn, error) {
	return nil, fmt.Errorf("retention test driver requires its connector")
}

type retentionConn struct{ recorder *retentionRecorder }

func (conn *retentionConn) Prepare(query string) (driver.Stmt, error) {
	return &retentionStmt{recorder: conn.recorder, query: query}, nil
}

func (*retentionConn) Close() error { return nil }

func (*retentionConn) Begin() (driver.Tx, error) {
	return nil, fmt.Errorf("retention test does not use transactions")
}

type retentionStmt struct {
	recorder *retentionRecorder
	query    string
}

func (*retentionStmt) Close() error  { return nil }
func (*retentionStmt) NumInput() int { return -1 }

func (stmt *retentionStmt) Exec([]driver.Value) (driver.Result, error) {
	stmt.recorder.execs = append(stmt.recorder.execs, stmt.query)
	return driver.RowsAffected(0), nil
}

func (stmt *retentionStmt) Query([]driver.Value) (driver.Rows, error) {
	switch {
	case strings.Contains(stmt.query, "FROM system.tables"):
		return &retentionRows{
			columns: []string{"create_table_query", "storage_policy"},
			values:  []driver.Value{stmt.recorder.create, ""},
		}, nil
	case strings.Contains(stmt.query, "FROM system.columns"):
		return &retentionRows{columns: []string{"default_kind"}, values: []driver.Value{"DEFAULT"}}, nil
	case strings.Contains(stmt.query, "FROM system.parts"):
		return &retentionRows{columns: []string{"count()"}, values: []driver.Value{int64(1)}}, nil
	default:
		return nil, fmt.Errorf("unexpected retention query: %s", stmt.query)
	}
}

type retentionRows struct {
	columns []string
	values  []driver.Value
	read    bool
}

func (rows *retentionRows) Columns() []string { return rows.columns }
func (*retentionRows) Close() error           { return nil }

func (rows *retentionRows) Next(destination []driver.Value) error {
	if rows.read {
		return io.EOF
	}
	rows.read = true
	copy(destination, rows.values)
	return nil
}

func openRetentionRecorder(t *testing.T, create string) (*gorm.DB, *retentionRecorder) {
	t.Helper()
	recorder := &retentionRecorder{create: create}
	sqlDB := sql.OpenDB(retentionConnector{recorder: recorder})
	t.Cleanup(func() {
		if err := sqlDB.Close(); err != nil {
			t.Errorf("close recorder: %v", err)
		}
	})
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: sqlDB, PreferSimpleProtocol: true}), &gorm.Config{
		DisableAutomaticPing: true,
	})
	if err != nil {
		t.Fatalf("open retention recorder: %v", err)
	}
	return db, recorder
}

func TestApplyTTLSkipsMaterializeAndOptimizeWithoutRollup(t *testing.T) {
	tests := []struct {
		name      string
		create    string
		retention Retention
		rules     []string
		wantExec  string
	}{
		{
			name:      "remove TTL",
			create:    "CREATE TABLE token_prices (x Int64) TTL block_time + toIntervalDay(30) SETTINGS x = 1",
			retention: Retention{TokenPriceRollupDays: 7},
			wantExec:  "ALTER TABLE token_prices REMOVE TTL",
		},
		{
			name:      "zero rollup days",
			create:    "CREATE TABLE token_prices (x Int64)",
			retention: Retention{},
			rules:     []string{"block_time + toIntervalDay(30)"},
			wantExec:  "ALTER TABLE token_prices MODIFY TTL block_time + toIntervalDay(30)",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			db, recorder := openRetentionRecorder(t, test.create)
			err := ApplyTTL(context.Background(), db, test.retention, []TableTTL{{Table: "token_prices", Rules: test.rules}})
			if err != nil {
				t.Fatalf("ApplyTTL() error = %v", err)
			}
			if len(recorder.execs) != 1 || recorder.execs[0] != test.wantExec {
				t.Fatalf("executed statements = %v, want only %q", recorder.execs, test.wantExec)
			}
		})
	}
}
