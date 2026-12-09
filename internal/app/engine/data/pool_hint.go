package data

import (
	"context"
	"errors"
	"fmt"

	"github.com/AloneAtWar/chainstream-market/internal/app/engine/biz"
	"github.com/AloneAtWar/chainstream-market/internal/pkg/pgdb"
	"gorm.io/gorm"
)

type poolHintRepo struct {
	db *gorm.DB
}

// NewPoolHintRepo reads unverified pool location hints from PostgreSQL registry_pools.
//
// NewPoolHintRepo 从 PostgreSQL 的 registry_pools 读取未校验的池子定位提示。
func NewPoolHintRepo(db *gorm.DB) biz.PoolHintStore {
	return &poolHintRepo{db: db}
}

// NewPoolHintStore uses the PostgreSQL state store's existing connection pool.
//
// NewPoolHintStore 使用 PostgreSQL 状态存储已有的连接池。
func NewPoolHintStore(state biz.StateStore) biz.PoolHintStore {
	if repo, ok := state.(*stateRepo); ok && repo != nil {
		return NewPoolHintRepo(repo.db)
	}
	return nil
}

func (repo *poolHintRepo) LookupPoolHint(ctx context.Context, chainID uint64, poolID string) (biz.PoolHint, bool, error) {
	if repo == nil || repo.db == nil || chainID == 0 || poolID == "" {
		return biz.PoolHint{}, false, nil
	}
	var row pgdb.PoolRow
	err := repo.db.WithContext(ctx).Model(&pgdb.PoolRow{}).
		Select(pgdb.PoolColumns).
		Where("chain_id = ? AND pool_id = ?", int64(chainID), poolID).
		Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return biz.PoolHint{}, false, nil
	}
	if err != nil {
		return biz.PoolHint{}, false, fmt.Errorf("postgres pool hint: %w", err)
	}
	pool := row.Pool()
	return biz.PoolHint{
		PoolID:      pool.PoolID,
		PoolAddress: pool.PoolID,
		Protocol:    pool.Protocol,
		DexAddress:  pool.DexAddress,
		Metadata:    pool.Metadata,
	}, true, nil
}
