package aave

import (
	"strings"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/service/repository"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/worker"
)

type Aave struct {
	Name           string
	PoolAddress    string
	PoolAPYAddress string
	ChainId        int64
	Protocol       string
	Wk             *worker.Worker
	Repo           *repository.Repository
	Description    string
}

func (p *Aave) GetPoolAddress() string {
	return strings.ToLower(p.PoolAddress)
}
func (p *Aave) GetPoolAPYAddress() string {
	return strings.ToLower(p.PoolAPYAddress)
}
func (p *Aave) GetName() string {
	return p.Name
}
func (p *Aave) GetChainId() int64 {
	return p.ChainId
}
func (p *Aave) GetProtocol() string {
	return p.Protocol
}
func (p *Aave) GetDescription() string {
	return p.Description
}
