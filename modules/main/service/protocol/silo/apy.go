package silo

import (
	"context"
)

func (p *Silo) GetAPY(ctx context.Context) (float64, error) {
	return p.Repo.GetAPY(ctx, p.Wk.ENVConfig.TOKEN_ADDRESS, p.PoolAddress, int(p.ChainId), p.Protocol)
}
