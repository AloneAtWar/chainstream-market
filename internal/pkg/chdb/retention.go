package chdb

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/AloneAtWar/chainstream-market/internal/pkg/config"
	"gorm.io/gorm"
)

// Retention ages rows out of the tables by their block time, or a candle's
// open time. Zero days keeps rows. Every fact table is partitioned by month,
// and the trade and raw tables drop a month's parts whole once its newest
// row has expired, so rows outlive their age by up to a month.
type Retention struct {
	// StoragePolicy is given to each table that ColdAfterDays moves. It must
	// contain a volume named "default", the volume of a table created
	// without a policy, and ColdVolume. ClickHouse cannot take it back.
	StoragePolicy string
	ColdVolume    string
	// ColdAfterDays moves parts whose newest row is this old to ColdVolume.
	ColdAfterDays int

	// TradesDays deletes market-engine's trades.
	TradesDays int
	// TokenPriceRollupDays collapses older token_prices rows into the
	// latest row per token in each part, which merges leave at about one per
	// token and month, so every token keeps its last price.
	TokenPriceRollupDays int
	// CandleCompactDays keeps only the last version of older candle
	// buckets. It must reach past the deepest reorg, since a rewind can only
	// restore versions that are still stored.
	CandleCompactDays int
	// CandleDays deletes candles of an interval; intervals left out stay.
	CandleDays map[time.Duration]int

	// RawTransfersDays, RawTradesDays and OracleUpdatesDays delete
	// ch-loader's raw facts. Asset and pool facts stay.
	RawTransfersDays  int
	RawTradesDays     int
	OracleUpdatesDays int
}

// NewRetention turns the retention section of a clickhouse config into a
// Retention.
func NewRetention(retention *config.Retention) Retention {
	return Retention{
		StoragePolicy: retention.GetStoragePolicy(), ColdVolume: retention.GetColdVolume(),
		ColdAfterDays: int(retention.GetColdAfterDays()), TradesDays: int(retention.GetTradesDays()),
		TokenPriceRollupDays: int(retention.GetTokenPriceRollupDays()),
		CandleCompactDays:    int(retention.GetCandleCompactDays()), CandleDays: retention.CandleDayDurations(),
		RawTransfersDays: int(retention.GetRawTransfersDays()), RawTradesDays: int(retention.GetRawTradesDays()),
		OracleUpdatesDays: int(retention.GetOracleUpdatesDays()),
	}
}

// Validate reports a negative age or a cold tier configured by halves.
func (retention Retention) Validate() error {
	days := []int{
		retention.ColdAfterDays, retention.TradesDays, retention.TokenPriceRollupDays, retention.CandleCompactDays,
		retention.RawTransfersDays, retention.RawTradesDays, retention.OracleUpdatesDays,
	}
	for interval, age := range retention.CandleDays {
		if interval < time.Second || interval%time.Second != 0 {
			return fmt.Errorf("clickhouse retention: candle interval %s must be whole seconds", interval)
		}
		days = append(days, age)
	}
	if slices.Min(days) < 0 {
		return errors.New("clickhouse retention: days must not be negative")
	}
	if (retention.StoragePolicy == "") != (retention.ColdAfterDays == 0) {
		return errors.New("clickhouse retention: storage policy and cold after days go together")
	}
	if retention.ColdAfterDays > 0 && (!identifier.MatchString(retention.StoragePolicy) || !identifier.MatchString(retention.ColdVolume)) {
		return fmt.Errorf("clickhouse retention: invalid storage policy %q or cold volume %q",
			retention.StoragePolicy, retention.ColdVolume)
	}
	return nil
}

// TableTTL is one table's TTL rules in ClickHouse syntax.
type TableTTL struct {
	Table string
	Rules []string
}

func days(column string, age int) string {
	return fmt.Sprintf("%s + toIntervalDay(%d)", column, age)
}

// deleteRules returns a DELETE rule after deleteDays and, when it comes
// sooner, a move to the cold volume.
func (retention Retention) deleteRules(column string, deleteDays int) []string {
	var rules []string
	if retention.ColdAfterDays > 0 && (deleteDays == 0 || retention.ColdAfterDays < deleteDays) {
		rules = append(rules, retention.coldRule(column))
	}
	if deleteDays > 0 {
		rules = append(rules, days(column, deleteDays))
	}
	return rules
}

func (retention Retention) coldRule(column string) string {
	return days(column, retention.ColdAfterDays) + " TO VOLUME '" + retention.ColdVolume + "'"
}

// latest sets each column to its value at the highest version, and the
// version column to that maximum.
func latest(version string, columns ...string) string {
	return latestColumns(version, columns...) + fmt.Sprintf(", %s = max(%s)", version, version)
}

// latestColumns sets each column to its value at version. version may be a
// tuple, so it is not assigned back.
func latestColumns(version string, columns ...string) string {
	sets := make([]string, 0, len(columns))
	for _, column := range columns {
		sets = append(sets, fmt.Sprintf("%s = argMax(%s, %s)", column, column, version))
	}
	return strings.Join(sets, ", ")
}

// EngineTTL returns the rules for market-engine's tables. blocks keeps
// every row: it is small and holds each chain's head.
func (retention Retention) EngineTTL() []TableTTL {
	prices := retention.deleteRules("block_time", 0)
	if retention.TokenPriceRollupDays > 0 {
		// price_version is the stored (block_height, revision_height) key.
		// argMax's second argument has to be that column. A tuple expression
		// is not in the part and breaks MODIFY TTL on ClickHouse 25.8.
		prices = append(prices, days("block_time", retention.TokenPriceRollupDays)+
			" GROUP BY chain_id, token SET "+
			latest("price_version", "block_time", "price_usd", "source", "hops", "liquidity_usd", "expires_after", "revision_height", "block_height"))
	}
	candles := retention.deleteRules("open_time", 0)
	if retention.CandleCompactDays > 0 {
		candles = append(candles, days("open_time", retention.CandleCompactDays)+
			" GROUP BY chain_id, subject, key, interval_seconds, open_time SET "+
			latest("update_height", "open", "high", "low", "close", "volume_base", "volume_usd", "trades"))
	}
	intervals := make([]time.Duration, 0, len(retention.CandleDays))
	for interval, age := range retention.CandleDays {
		if age > 0 {
			intervals = append(intervals, interval)
		}
	}
	slices.Sort(intervals)
	for _, interval := range intervals {
		candles = append(candles, fmt.Sprintf("%s WHERE interval_seconds = %d",
			days("open_time", retention.CandleDays[interval]), interval/time.Second))
	}
	return []TableTTL{
		{"trades", retention.deleteRules("block_time", retention.TradesDays)},
		{"token_prices", prices},
		{"candles", candles},
	}
}

// RawTTL returns the rules for ch-loader's tables.
func (retention Retention) RawTTL() []TableTTL {
	return []TableTTL{
		{"raw_transfers", retention.deleteRules("block_time", retention.RawTransfersDays)},
		{"raw_trades", retention.deleteRules("block_time", retention.RawTradesDays)},
		{"oracle_updates", retention.deleteRules("block_time", retention.OracleUpdatesDays)},
		{"asset_facts", retention.deleteRules("block_time", 0)},
		{"pool_facts", retention.deleteRules("block_time", 0)},
	}
}

// tableTTL finds the TTL clause in a table's CREATE statement, which
// ClickHouse writes before SETTINGS.
var tableTTL = regexp.MustCompile(`\) TTL (.*?)(?: SETTINGS |$)`)

// columnNeedsMaterialize reports whether ClickHouse can MATERIALIZE the
// column. A column created without a default expression, such as
// revision_height on the original token_prices table, rejects the statement.
// columnNeedsMaterialize 表示这一列能否执行 MATERIALIZE。建表时没有默认表达式的列
// （例如最初的 revision_height）执行这条语句会直接报错。
func columnNeedsMaterialize(defaultKind string) bool {
	return defaultKind == "DEFAULT" || defaultKind == "MATERIALIZED"
}

// MaterializeColumns writes defaulted columns into existing parts before a
// TTL rule may name them. Columns stored without a default are left alone.
// MaterializeColumns 把带默认值的列写进已有 part。没有默认表达式的列会跳过。
func MaterializeColumns(ctx context.Context, db *gorm.DB, table string, columns ...string) error {
	for _, column := range columns {
		var kind string
		err := db.WithContext(ctx).Raw(`SELECT default_kind FROM system.columns
			WHERE database = currentDatabase() AND table = ? AND name = ?`, table, column).Row().Scan(&kind)
		if err != nil {
			return fmt.Errorf("clickhouse: read %s.%s default: %w", table, column, err)
		}
		if !columnNeedsMaterialize(kind) {
			continue
		}
		statement := fmt.Sprintf("ALTER TABLE %s MATERIALIZE COLUMN %s SETTINGS mutations_sync = 2", table, column)
		if err := db.WithContext(ctx).Exec(statement).Error; err != nil {
			return fmt.Errorf("clickhouse: materialize %s.%s: %w", table, column, err)
		}
	}
	return nil
}

// applyLightweightDeletes merges away delete masks before MODIFY TTL.
// ClickHouse 25.8 rejects the TTL mutation while a part still has one.
// applyLightweightDeletes 在修改 TTL 之前合并掉轻量删除标记。
// ClickHouse 25.8 会在分片仍带删除标记时拒绝这条 TTL 变更。
func applyLightweightDeletes(ctx context.Context, db *gorm.DB, table string) error {
	var marked int64
	err := db.WithContext(ctx).Raw(`SELECT count() FROM system.parts
		WHERE database = currentDatabase() AND table = ? AND active AND has_lightweight_delete`, table).Row().Scan(&marked)
	if err != nil {
		return fmt.Errorf("clickhouse: read %s lightweight deletes: %w", table, err)
	}
	if marked == 0 {
		return nil
	}
	statement := fmt.Sprintf("OPTIMIZE TABLE %s FINAL", table)
	if err := db.WithContext(ctx).Exec(statement).Error; err != nil {
		return fmt.Errorf("clickhouse: apply lightweight deletes on %s: %w", table, err)
	}
	return nil
}

// ApplyTTL gives each table retention's storage policy and its TTL rules,
// or removes its TTL when it has no rules. A table whose TTL already matches
// is left alone: changing a TTL rewrites the table's parts in the background.
func ApplyTTL(ctx context.Context, db *gorm.DB, retention Retention, ttls []TableTTL) error {
	if err := retention.Validate(); err != nil {
		return err
	}
	db = db.WithContext(ctx)
	for _, ttl := range ttls {
		var create, policy string
		if err := db.Raw(`SELECT create_table_query, storage_policy FROM system.tables
			WHERE database = currentDatabase() AND name = ?`, ttl.Table).Row().Scan(&create, &policy); err != nil {
			return fmt.Errorf("clickhouse retention: read %s: %w", ttl.Table, err)
		}
		if retention.StoragePolicy != "" && policy != retention.StoragePolicy {
			if err := db.Exec(fmt.Sprintf("ALTER TABLE %s MODIFY SETTING storage_policy = '%s'",
				ttl.Table, retention.StoragePolicy)).Error; err != nil {
				return fmt.Errorf("clickhouse retention: set %s storage policy: %w", ttl.Table, err)
			}
		}
		current := ""
		if match := tableTTL.FindStringSubmatch(create); match != nil {
			current = match[1]
		}
		want := strings.Join(ttl.Rules, ", ")
		same, err := sameTTL(db, current, want)
		if err != nil {
			return fmt.Errorf("clickhouse retention: compare %s TTL: %w", ttl.Table, err)
		}
		if same {
			continue
		}
		if ttl.Table == "token_prices" && want != "" && retention.TokenPriceRollupDays > 0 {
			if err := MaterializeColumns(ctx, db, ttl.Table, "revision_height", "expires_after", "price_version"); err != nil {
				return err
			}
			if err := applyLightweightDeletes(ctx, db, ttl.Table); err != nil {
				return err
			}
		}
		statement := "ALTER TABLE " + ttl.Table + " REMOVE TTL"
		if want != "" {
			statement = "ALTER TABLE " + ttl.Table + " MODIFY TTL " + want
		}
		if err := db.Exec(statement).Error; err != nil {
			return fmt.Errorf("clickhouse retention: set %s TTL: %w", ttl.Table, err)
		}
	}
	return nil
}

// sameTTL compares two TTL clauses as ClickHouse formats them, since a
// stored clause reads differently from the one that set it.
func sameTTL(db *gorm.DB, current, want string) (bool, error) {
	if current == "" || want == "" {
		return current == want, nil
	}
	var same bool
	err := db.Raw(`SELECT formatQuerySingleLine(?) = formatQuerySingleLine(?)`,
		"ALTER TABLE t MODIFY TTL "+current, "ALTER TABLE t MODIFY TTL "+want).Row().Scan(&same)
	return same, err
}
