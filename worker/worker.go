package worker

import (
	"errors"
	"os"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/config"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	worker "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service/worker/subscriber"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	//"context"
	//"os"
)

type ExtendConfig struct {
	NodeURL string

	CollectFeeWallet    string
	ThresholdCollectFee string
	CollectFeeRate      float64
}
type Worker struct {
	worker.Worker
	ENVConfig    *config.Config
	ExtendConfig *ExtendConfig
	Id           int
}

func (wk *Worker) LoadENVConfig(config *config.Config) {
	base_url := wk.Config.GetServiceName()
	node_url := wk.Config.ReadVAR(base_url + "/node/URL")
	if node_url == "" {
		log.Error("NODE_URL is empty", "LoadENVConfig")
		panic(errors.New("NODE_URL is empty"))
	}

	collect_fee_wallet := wk.Config.ReadVAR(base_url + "/config/COLLECT_FEE_WALLET")
	if collect_fee_wallet == "" {
		log.Error("COLLECT_FEE_WALLET is empty", "LoadENVConfig")
		panic(errors.New("COLLECT_FEE_WALLET is empty"))
	}
	threshold_collect_fee := wk.Config.ReadVAR(base_url + "/config/COLLECT_THRESHOLD")
	if threshold_collect_fee == "" {
		log.Error("THRESHOLD_COLLECT_FEE is empty", "LoadENVConfig")
		panic(errors.New("THRESHOLD_COLLECT_FEE is empty"))
	}
	collect_fee_rate := wk.Config.ReadVAR(base_url + "/config/COLLECT_FEE_RATE")
	if collect_fee_rate == "" {
		log.Error("COLLECT_FEE_RATE is empty", "LoadENVConfig")
		panic(errors.New("COLLECT_FEE_RATE is empty"))
	}
	collect_fee_rate_float64 := utils.StringToFloat64(collect_fee_rate)
	if collect_fee_rate_float64 <= 0 {
		log.Error("COLLECT_FEE_RATE is less than 0", "LoadENVConfig")
		panic(errors.New("COLLECT_FEE_RATE is less than 0"))
	}

	strategy_id := wk.Config.ReadVAR(base_url + "/config/STRATEGY_ID")
	if strategy_id == "" {
		log.Error("STRATEGY_ID is empty", "LoadENVConfig")
		panic(errors.New("STRATEGY_ID is empty"))
	}

	wk.ExtendConfig = &ExtendConfig{
		NodeURL:             node_url,
		CollectFeeWallet:    collect_fee_wallet,
		ThresholdCollectFee: threshold_collect_fee,
		CollectFeeRate:      collect_fee_rate_float64,
	}
	wk.ENVConfig = config
	wk.ENVConfig.StrategyId = strategy_id
	env := os.Getenv("ENV")
	if env == "test" {
		//15minutes
		wk.ENVConfig.COOLDOWN_MOVE = 15

	} else if env == "prod" || env == "local" {
		// wk.ENVConfig.StrategyId = "69314ec9510c5f0ed9e33964"
	}
}
