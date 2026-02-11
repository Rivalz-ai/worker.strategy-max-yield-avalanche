package euler

import (
	"strings"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/service/repository"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/worker"
)

type Euler struct {
	Name           string
	PoolAddress    string
	PoolAPYAddress string
	ChainId        int64
	Protocol       string
	Wk             *worker.Worker
	Repo           *repository.Repository
	Description    string
}

func (p *Euler) GetPoolAddress() string {
	return strings.ToLower(p.PoolAddress)
}
func (p *Euler) GetPoolAPYAddress() string {
	return strings.ToLower(p.PoolAPYAddress)
}
func (p *Euler) GetName() string {
	return p.Name
}
func (p *Euler) GetChainId() int64 {
	return p.ChainId
}
func (p *Euler) GetProtocol() string {
	return p.Protocol
}
func (p *Euler) GetDescription() string {
	return p.Description
}
