package service

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	//"github.com/KOPs-ai/worker-strategy.hyperevm-prjx/platform/db/mongo"
	"time"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/config"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/dto"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/queue"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/service/protocol"
	protocolAave "github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/service/protocol/aave"
	protocolEuler "github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/service/protocol/euler"
	protocolFluid "github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/service/protocol/fluid"
	protocolSilo "github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/service/protocol/silo"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/service/repository"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	localUtils "github.com/Rivalz-ai/worker-strategy.max-yield-v2/utils"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/worker"
	"golang.org/x/sync/errgroup"
)

type MainService struct {
	wk           *worker.Worker
	Repo         *repository.Repository
	QueueService *queue.QueueService
	Pools        []protocol.Protocol
}

func (sv *MainService) Init(wk *worker.Worker) {
	sv.wk = wk
	sv.Repo = &repository.Repository{}
	sv.Repo.Init(wk)
	sv.QueueService = &queue.QueueService{}
	sv.QueueService.Init(wk)
	env := os.Getenv("ENV")
	if env == "local" {
		// sv.wk.ENVConfig.RebalanceInterval = 10 * time.Second
	}
	sv.MappingPools(sv.wk.ENVConfig.Pools)

}
func (sv *MainService) MappingPools(configPools []config.PoolConfig) {
	for _, p := range configPools {
		if p.Protocol == "fluid" {
			sv.Pools = append(sv.Pools, &protocolFluid.Fluid{Name: p.Name, PoolAddress: p.PoolAddress, ChainId: p.ChainId, Protocol: p.Protocol, Wk: sv.wk, Repo: sv.Repo, PoolAPYAddress: p.PoolAPYAddress, Description: p.Description})
		} else if p.Protocol == "aave" {
			sv.Pools = append(sv.Pools, &protocolAave.Aave{Name: p.Name, PoolAddress: p.PoolAddress, ChainId: p.ChainId, Protocol: p.Protocol, Wk: sv.wk, Repo: sv.Repo, PoolAPYAddress: p.PoolAPYAddress, Description: p.Description})
		} else if p.Protocol == "euler" {
			sv.Pools = append(sv.Pools, &protocolEuler.Euler{Name: p.Name, PoolAddress: p.PoolAddress, ChainId: p.ChainId, Protocol: p.Protocol, Wk: sv.wk, Repo: sv.Repo, PoolAPYAddress: p.PoolAPYAddress, Description: p.Description})
		} else if p.Protocol == "silo" {
			sv.Pools = append(sv.Pools, &protocolSilo.Silo{Name: p.Name, PoolAddress: p.PoolAddress, ChainId: p.ChainId, Protocol: p.Protocol, Wk: sv.wk, Repo: sv.Repo, PoolAPYAddress: p.PoolAPYAddress, Description: p.Description})
		} else {
			log.Error("Protocol not found: "+p.Protocol, "MappingPools")
		}
	}
}

/*
logic xử lý concurrency
-worker đang rebalance, user deposit => deposit bình thường, tạo tokenid mới
-worker đang rebalance, user withdraw=> withdraw bình thường
-user deposit, worker đợi => worker rebalance bình thường, ko lo có 2 position tokenid
-user withdraw, worker rebalance đợi => hủy rebalance
*/
func (sv *MainService) Run(ctx context.Context) error {
	fmt.Println("//////////////////////////////Run started")
	//load all user strategies
	userStrategies, err := sv.Repo.LoadUserStrategies(ctx, "", "")
	if err != nil {
		log.Error("Main: Load User Strategies: "+err.Error(), "Run", err)
		return err
	}
	if len(userStrategies) == 0 {
		log.Info("No User Strategies", "Run", "No User Strategies")
		return nil
	}
	//load strategy data, tất cả user dc load lên có cùng strategy id
	strategyData, err := sv.Repo.GetStrategyByID(ctx, sv.wk.ENVConfig.StrategyId)
	if err != nil {
		log.Error("Load Strategy By ID: "+err.Error(), "Run", err)
		return err
	}

	env := os.Getenv("ENV")
	if env == "local" {
		for _, userStrategy := range userStrategies {
			_userStrategy := userStrategy
			//run worker deposit
			fmt.Println("////Run process", _userStrategy.WalletAddress, _userStrategy.OrchestratorAddress)
			err := sv.Process(ctx, &_userStrategy, strategyData)
			if err != nil {
				log.Error(err.Error(), "Process", "Run")
			}
		}
	} else {
		g := new(errgroup.Group)
		g.SetLimit(sv.wk.ENVConfig.MAX_THREAD)
		for _, userStrategy := range userStrategies {
			_userStrategy := userStrategy
			g.Go(func() error {
				//run worker deposit
				fmt.Println("////Run process", _userStrategy.WalletAddress, _userStrategy.OrchestratorAddress)
				err := sv.Process(ctx, &_userStrategy, strategyData)
				if err != nil {
					log.Error(err.Error(), "Process", _userStrategy)
					return err
				}
				return nil
			})
		}
		if err := g.Wait(); err != nil {
			log.Error("Error: "+err.Error(), "Run")
			return err
		}
	}

	fmt.Println("/////////////////////////////////Run finished")
	//run worker withdraw
	//run worker deposit
	return nil
}
func (sv *MainService) Process(ctx context.Context, userStrategy *dto.StrategyUser, strategyData *dto.Strategy) error {
	if userStrategy == nil {
		log.Error("User Strategy is nil", "Process")
		return errors.New("userStrategy is nil")
	}
	if strategyData == nil {
		log.Error("Strategy Data is nil", "Process")
		return errors.New("strategyData is nil")
	}
	//
	logData := utils.Dictionary()
	logData["userStrategy"] = userStrategy
	logData["strategyData"] = strategyData
	//lấy process từ queue: deposit, withdraw, rebalance nếu có
	process := "rebalance"
	processItem, err := sv.QueueService.ReadFirstItemFromQueue(ctx, userStrategy)
	if err != nil {
		log.Error("Read Last Item From Queue: "+err.Error(), "Process")
		return err
	}
	fmt.Printf("processItem: %v\n", processItem)
	var stepItem *queue.StrategyStepQueueItem
	if processItem != nil {
		//, lấy theo transaction id để tránh lúc insert step có thể sai thứ tự nhưng transactionId theo ProcessItem trong queue sẽ ko sai
		stepItem, err = sv.QueueService.ReadFirstStepItemFromQueue(ctx, userStrategy, processItem.TransactionID)
		if err != nil {
			log.Error("Read Last Step Item From Queue: "+err.Error(), "Process")
			return err
		}
		process = processItem.Type
		fmt.Printf("stepItem: %v\n", stepItem)
	}
	fmt.Println("process type: ", process)
	//deposit và withdraw của user thì ưu tiên 5s 1 lần, còn rebalance 1 phút
	switch process {
	case "deposit":
		err = sv.UserDeposit(ctx, userStrategy, strategyData, stepItem)
	case "withdraw":
		err = sv.UserWithdraw(ctx, userStrategy, strategyData, stepItem)
	case "rebalance":
		key := userStrategy.StrategyID + "-" + userStrategy.WalletAddress + "-" + userStrategy.OrchestratorAddress
		//lock biến RebalanceInterval bằng sync.Mutex, lấy thời gian của key nếu > config.RebalanceInterval thì xử lý, nếu < thì skip
		t := time.Now().UTC()
		lastRebalanceTime := localUtils.GetRebalanceInterval(key)
		if lastRebalanceTime == nil {
			lastRebalanceTime = &t
			localUtils.UpdateRebalanceInterval(key, lastRebalanceTime)
			return nil
		} else { //nếu thời gian rebalance trước đó đã hơn phút thời gian config.RebalanceInterval thì xử lý rebalance, nếu < thì skip
			if time.Since(*lastRebalanceTime) > sv.wk.ENVConfig.RebalanceInterval { //cập nhật thời gian rebalance mới
				localUtils.UpdateRebalanceInterval(key, &t)
				err = sv.Rebalance(ctx, userStrategy, strategyData, stepItem)
			} else {
				return nil
			}
		}
	}
	if err != nil {
		//nếu trong err message co chứa THIRDWEB_ERROR thì UpdatetrategyUserStatus inActive với lý do THIRDWEB_ERROR
		if strings.Contains(err.Error(), "THIRDWEB_ERROR") {
			err = sv.Repo.UpdatetrategyUserStatus(ctx, userStrategy.StrategyID, userStrategy.WalletAddress, "pending", err.Error())
			if err != nil {
				log.Error("Update Strategy User Status: "+err.Error(), "Process", logData)
				return err
			}
		}
		log.Error("Process: "+err.Error(), "Process", logData)
	}
	return err
}
