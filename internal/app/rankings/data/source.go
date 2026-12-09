package data

import (
	"context"
	"fmt"
	"time"

	"github.com/AloneAtWar/chainstream-market/internal/app/rankings/biz"
	"github.com/AloneAtWar/chainstream-market/internal/pkg/chdb"
	"github.com/AloneAtWar/chainstream-market/internal/pkg/model"
	"github.com/shopspring/decimal"
	"gorm.io/gorm"
)

// rankingSource reads market-engine's ClickHouse output.
type rankingSource struct {
	db *gorm.DB
}

// NewRankingSource returns what the refreshers read market-engine's output
// through.
func NewRankingSource(data *Data) biz.RankingSource { return &rankingSource{db: data.market} }

// ChainHead returns the time of the highest stored block.
func (source *rankingSource) ChainHead(ctx context.Context, chainID uint64) (time.Time, bool, error) {
	var rows []chdb.BlockRow
	err := source.db.WithContext(ctx).Select("block_time").Where("chain_id = ?", chainID).
		Order("block_height DESC").Limit(1).Find(&rows).Error
	if err != nil {
		return time.Time{}, false, fmt.Errorf("clickhouse store: query chain head: %w", err)
	}
	if len(rows) == 0 {
		return time.Time{}, false, nil
	}
	return rows[0].BlockTime.UTC(), true, nil
}

func (source *rankingSource) chainHeight(ctx context.Context, chainID uint64) (int64, error) {
	var head int64
	err := source.db.WithContext(ctx).Raw(`SELECT coalesce(max(block_height), 0) FROM blocks WHERE chain_id = ?`, chainID).Scan(&head).Error
	if err != nil {
		return 0, fmt.Errorf("clickhouse store: query chain head: %w", err)
	}
	return head, nil
}

// TokenActivity reads each bucket's current version first, then sums the
// buckets per token. Buckets chain open to previous close, so the earliest
// bucket's open is the price the window started at.
func (source *rankingSource) TokenActivity(ctx context.Context, chainID uint64, interval time.Duration, since time.Time) ([]model.TokenActivity, error) {
	if interval < time.Second {
		return nil, fmt.Errorf("clickhouse store: activity interval %s is below one second", interval)
	}
	var rows []struct {
		Key       string
		VolumeUSD decimal.Decimal `gorm:"column:volume_usd"`
		Trades    uint64
		Open      decimal.Decimal
		Close     decimal.Decimal
	}
	err := source.db.WithContext(ctx).Raw(`
		SELECT key, sum(bucket_volume) AS volume_usd, sum(bucket_trades) AS trades,
			argMin(bucket_open, open_time) AS open, argMax(bucket_close, open_time) AS close
		FROM (
			SELECT key, open_time,
				argMax(volume_usd, update_height) AS bucket_volume,
				argMax(trades, update_height) AS bucket_trades,
				argMax(open, update_height) AS bucket_open,
				argMax(close, update_height) AS bucket_close
			FROM candles
			WHERE chain_id = ? AND subject = 'token' AND interval_seconds = ? AND open_time >= ?
			GROUP BY key, open_time
		)
		GROUP BY key`,
		chainID, uint32(interval/time.Second), since).Scan(&rows).Error
	if err != nil {
		return nil, fmt.Errorf("clickhouse store: query activity: %w", err)
	}
	if len(rows) == 0 {
		return nil, nil
	}
	activity := make([]model.TokenActivity, len(rows))
	for index, row := range rows {
		activity[index] = model.TokenActivity{
			Token: row.Key, VolumeUSD: row.VolumeUSD, Trades: int64(row.Trades), Open: row.Open, Close: row.Close,
		}
	}
	return activity, nil
}

// LatestQuotes finds recently priced tokens by block_time, which the monthly
// partitions and their min/max index narrow to recent parts, then reads each
// one's latest row through the (chain_id, token) sort key.
func (source *rankingSource) LatestQuotes(ctx context.Context, chainID uint64, since time.Time, tokens []string) ([]model.TokenQuote, error) {
	head, err := source.chainHeight(ctx, chainID)
	if err != nil {
		return nil, err
	}
	filter, args := "", []any{chainID}
	if !since.IsZero() {
		// block_time misses a revision of an older price written later.
		// revision_height after the last block before the window catches it.
		// Limit expiry candidates before ranking their full history, including
		// a later row that clears an earlier expiry.
		filter = ` AND (token IN (
			SELECT token FROM token_prices
			WHERE chain_id = ? AND (
				block_time >= ?
				OR revision_height > (
					SELECT max(block_height) FROM blocks WHERE chain_id = ? AND block_time < ?
				)
			))
				OR token IN (
					SELECT token FROM (
						SELECT token, argMax(expires_after, (block_height, revision_height)) AS latest_expires
						FROM token_prices
						WHERE chain_id = ? AND token IN (
							SELECT token FROM token_prices
							WHERE chain_id = ? AND expires_after > 0 AND expires_after < ?
								AND expires_after >= (SELECT coalesce(max(block_height), 0) FROM blocks WHERE chain_id = ? AND block_time < ?)
						)
						GROUP BY token
						HAVING latest_expires > 0 AND latest_expires < ?
							AND latest_expires >= (SELECT coalesce(max(block_height), 0) FROM blocks WHERE chain_id = ? AND block_time < ?)
					)
				)`
		args = append(args,
			chainID, since, chainID, since,
			chainID, chainID, head, chainID, since,
			head, chainID, since,
		)
		if len(tokens) > 0 {
			filter += ` OR token IN ?`
			args = append(args, tokens)
		}
		filter += `)`
	}
	// The aliases name the model's columns; prefer_column_name_to_alias
	// keeps them from shadowing the columns the other aggregates read.
	var rows []chdb.TokenPriceRow
	err = source.db.WithContext(ctx).Raw(`
		SELECT token,
			argMax(price_usd, (block_height, revision_height)) AS price_usd,
			argMax(liquidity_usd, (block_height, revision_height)) AS liquidity_usd,
			argMax(block_height, (block_height, revision_height)) AS block_height,
			argMax(block_time, (block_height, revision_height)) AS block_time,
			argMax(toString(source), (block_height, revision_height)) AS source,
			argMax(expires_after, (block_height, revision_height)) AS expires_after,
			argMax(revision_height, (block_height, revision_height)) AS revision_height
		FROM token_prices
		WHERE chain_id = ?`+filter+`
		GROUP BY token
		SETTINGS prefer_column_name_to_alias = 1`, args...).Scan(&rows).Error
	if err != nil {
		return nil, fmt.Errorf("clickhouse store: query quotes: %w", err)
	}
	if len(rows) == 0 {
		return nil, nil
	}
	quotes := make([]model.TokenQuote, len(rows))
	for index, row := range rows {
		quote := model.TokenQuote{
			Token: row.Token, PriceUSD: row.PriceUSD, LiquidityUSD: row.LiquidityUSD,
			BlockHeight: row.BlockHeight, BlockTime: row.BlockTime.UTC(), RevisionHeight: row.RevisionHeight,
			ExpiresAfter: row.ExpiresAfter,
			Invalid:      !model.PriceCurrent(model.ParsePriceSource(row.Source), row.ExpiresAfter, head),
		}
		if quote.Invalid {
			quote.PriceUSD, quote.LiquidityUSD = decimal.Zero, decimal.Zero
		}
		quotes[index] = quote
	}
	return quotes, nil
}
