package silo

import (
	"strings"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/service/repository"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/worker"
)

type Silo struct {
	Name           string
	PoolAddress    string
	PoolAPYAddress string
	ChainId        int64
	Protocol       string
	Wk             *worker.Worker
	Repo           *repository.Repository
	Description    string
}

func (p *Silo) GetPoolAddress() string {
	return strings.ToLower(p.PoolAddress)
}
func (p *Silo) GetPoolAPYAddress() string {
	return strings.ToLower(p.PoolAPYAddress)
}
func (p *Silo) GetName() string {
	return p.Name
}
func (p *Silo) GetChainId() int64 {
	return p.ChainId
}
func (p *Silo) GetProtocol() string {
	return p.Protocol
}
func (p *Silo) GetDescription() string {
	return p.Description
}
