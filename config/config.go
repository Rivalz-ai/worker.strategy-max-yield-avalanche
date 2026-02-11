package config

import (
	"time"
)

type Config struct {
	Key               map[string]string
	StrategyId        string
	StrategyName      string
	StrategyType      string
	Protocols         map[int]string
	Pools             []PoolConfig
	THRESHOLD_MOVE    float64
	COOLDOWN_MOVE     int
	MAX_THREAD        int
	NUM_RETRY         int
	AssetDecimal      int
	TOKEN_ADDRESS     string
	ChainId           int64
	ClientTimeout     time.Duration
	RebalanceInterval time.Duration
}
type PoolConfig struct {
	Name           string
	PoolAddress    string
	PoolAPYAddress string
	ChainId        int64
	Protocol       string
	Description    string
}
