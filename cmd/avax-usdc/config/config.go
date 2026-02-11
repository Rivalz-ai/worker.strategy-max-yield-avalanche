package config

import (
	"time"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/config"
)

func GetConfig() *config.Config {
	return &config.Config{
		Key:            Key,
		StrategyId:     StrategyId,
		StrategyName:   StrategyName,
		StrategyType:   StrategyType,
		Protocols:      Protocols,
		Pools:          Pools,
		THRESHOLD_MOVE: THRESHOLD_MOVE,
		COOLDOWN_MOVE:  COOLDOWN_MOVE,
		MAX_THREAD:     MAX_THREAD,
		NUM_RETRY:      NUM_RETRY,
		AssetDecimal:   AssetDecimal,
		//ActionStatusFailed:     ActionStatusFailed,
		//ActionStatusSuccess:    ActionStatusSuccess,
		//ActionStatusProcessing: ActionStatusProcessing,
		TOKEN_ADDRESS: TOKEN_ADDRESS,
		//FEE_TOKEN_ADDRESS:      FEE_TOKEN_ADDRESS,
		ChainId:           ChainId,
		ClientTimeout:     ClientTimeout,
		RebalanceInterval: RebalanceInterval,
	}
}

var Key map[string]string = map[string]string{
	//aave
	"approve_aave_Avax":  "approve_aave",
	"supply_aave_Avax":   "supply_aave",
	"withdraw_aave_Avax": "withdraw_aave",

	//euler
	"approve_euler_9Summits":  "approve_euler",
	"supply_euler_9Summits":   "supply_euler",
	"withdraw_euler_9Summits": "withdraw_euler",

	//silo
	"approve_silo_Silo":  "approve_silo",
	"supply_silo_Silo":   "supply_silo",
	"withdraw_silo_Silo": "withdraw_silo",

	//
	"transferToOwner": "transferToOwner",
}
var StrategyId string = "6979cabf9ea9ac0169a92257"
var StrategyName string = "MaxYieldAvaxUSDC"
var StrategyType string = "max-yield"
var Protocols map[int]string = map[int]string{
	0: "aave",
	1: "euler",
	2: "silo",
}

var Pools = []config.PoolConfig{
	{Name: "Avax", PoolAddress: "0x794a61358d6845594f94dc1db02a252b5b4814ad", ChainId: ChainId, Protocol: "aave", PoolAPYAddress: "0x625e7708f30ca75bfd92586e17077590c60eb4cd", Description: "Aave"},
	{Name: "9Summits", PoolAddress: "0x4af3abe954259fb70b97c57ebd7ac1eb822028ef", ChainId: ChainId, Protocol: "euler", PoolAPYAddress: "0x4af3abe954259fb70b97c57ebd7ac1eb822028ef", Description: "Euler"},
	{Name: "Silo", PoolAddress: "0x606fe9a70338e798a292ca22c1f28c829f24048e", ChainId: ChainId, Protocol: "silo", PoolAPYAddress: "0x606fe9a70338e798a292ca22c1f28c829f24048e", Description: "Silo"},
}
var THRESHOLD_MOVE float64 = 0.75 //0.75%=(75/10000)*100
var COOLDOWN_MOVE int = 10080     //1week, only move when match THRESHOLD_MOVE and LastTimeMove is more than COOLDOWN_MOVE
var MAX_THREAD int = 100
var NUM_RETRY int = 3
var AssetDecimal int = 6

// var ActionStatusFailed string = "failed"
// var ActionStatusSuccess string = "success"
// var ActionStatusProcessing string = "processing"
// var ProcessingEventTimeout time.Duration = 30 * time.Minute
var TOKEN_ADDRESS string = "0xb97ef9ef8734c71904d8002f8b6bc66dd9c48a6e"

// var FEE_TOKEN_ADDRESS string = "0xb8ce59fc3717ada4c02eadf9682a9e934f625ebb"
var ChainId int64 = 43114 // aave
var ClientTimeout time.Duration = 1 * time.Minute
var RebalanceInterval time.Duration = 5 * time.Minute
