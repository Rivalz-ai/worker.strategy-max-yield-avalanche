package aave

import (
	"context"
)

func (p *Aave) GetAPY(ctx context.Context) (float64, error) {
	poolAddress := p.GetPoolAddress() //aave pool apy, deposit, withdraw lại là contract khác
	if p.PoolAPYAddress != "" {
		poolAddress = p.PoolAPYAddress
	}
	return p.Repo.GetAPY(ctx, p.Wk.ENVConfig.TOKEN_ADDRESS, poolAddress, int(p.ChainId), p.Protocol)
}
