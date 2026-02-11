package protocol

import (
	"context"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/dto"
)

type ProtocolIn struct {
	UserStrategy *dto.StrategyUser
	StrategyData *dto.Strategy
	Amount       string
	Apy          float64
	JobId        string
	ReferenceId  string
	PoolAddress  string
	IsWorker     bool
}
type Protocol interface {
	Approve(ctx context.Context, input ProtocolIn) (*dto.StrategyAction, error)
	Supply(ctx context.Context, input ProtocolIn) (*dto.StrategyAction, error)
	Withdraw(ctx context.Context, input ProtocolIn) (*dto.StrategyAction, error)
	GetSuppliedBalance(ctx context.Context, input ProtocolIn) (string, error)
	GetAPY(ctx context.Context) (float64, error)
	GetPoolAddress() string
	GetName() string
	GetChainId() int64
	GetProtocol() string
	GetDescription() string
}
