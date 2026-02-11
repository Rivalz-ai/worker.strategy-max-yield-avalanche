package handler

import (
	//"github.com/KOPs-ai/worker-strategy.hyperevm-prjx/modules/user/dto"
	"context"
	"fmt"
	"strings"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/queue"
	pService "github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/service"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/event"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/worker"
	//"errors"
)

type MainHandler struct {
	wk *worker.Worker
	sv *pService.MainService
}

func (handler *MainHandler) Init(wk *worker.Worker) {
	handler.wk = wk
	handler.sv = &pService.MainService{}
	handler.sv.Init(wk)
	//
}

// proces event that was trigger from user through kafka
func (handler *MainHandler) ProcessEvent(e event.Event, ctx context.Context) error {
	fmt.Println("event: ", e)
	if e.EventName != handler.wk.ENVConfig.StrategyId {
		log.Warn("Event is not supported", "ProcessEvent", e)
		return nil
	}
	data, err := utils.ItoDictionary(e.EventData)
	if err != nil {
		log.Warn("Data is not dictionary", "ProcessEvent", err)
		return nil
	}

	//
	event_type := utils.ItoString(data["type"])

	wallet_address := strings.ToLower(utils.ItoString(data["userAddress"]))
	orchestrator_address := strings.ToLower(utils.ItoString(data["orchestratorAddress"]))
	tx_hash := strings.ToLower(utils.ItoString(data["txHash"]))
	strategy_id := e.EventName
	//
	token_address := utils.ItoString(data["inputToken"])
	if wallet_address == "" {
		log.Error("Wallet Address is empty", "ProcessEvent", data)
		return nil
	}
	if orchestrator_address == "" {
		log.Error("Orchestrator Address is empty", "ProcessEvent", data)
		return nil
	}
	if strategy_id == "" {
		log.Error("Strategy ID is empty", "ProcessEvent", data)
		return nil
	}
	if token_address == "" {
		log.Error("Token Address is empty", "ProcessEvent", data)
		return nil
	}
	err = handler.sv.Repo.WriteEventLog(ctx, e, tx_hash)
	if err != nil {
		if err.Error() == "DUPLICATE" {
			log.Warn("Event ID is duplicate", "ProcessEvent", data)
			return nil
		}
		log.Error("Write Event Log: "+err.Error(), "ProcessEvent", data)
		return err
	}
	switch event_type {
	case "deposit":
		go func() {
			deposit_amount := utils.ItoString(data["amount"])
			if deposit_amount == "" {
				log.Error("Deposit Amount is empty", "ProcessEvent", data)
				return
			}
			//update strategy user status to active
			err := handler.sv.Repo.UpdateStrategyUserStatus(ctx, strategy_id, wallet_address, "active")
			if err != nil {
				log.Error("Update Strategy User Status: "+err.Error(), "ProcessEvent", data)
				return
			}
			//get strategyUser by wallet address and orchestrator address
			strategyUser, err := handler.sv.Repo.GetUserStrategy(ctx, wallet_address, orchestrator_address)
			if err != nil {
				log.Error("Get Strategy User By Wallet Address And Orchestrator Address: "+err.Error(), "ProcessEvent", data)
				return
			}
			if strategyUser == nil {
				log.Error("Strategy User is not found", "ProcessEvent", data)
				return
			}
			//push item to queue
			queueItem := &queue.QueueItemAddRequest{
				StrategyUser: strategyUser,
				IType:        "deposit",
				Tx:           tx_hash,
			}
			err = handler.sv.QueueService.AddItemToQueue(ctx, queueItem)
			if err != nil {
				log.Error("Add Item To Queue: "+err.Error(), "ProcessEvent", data)
				return
			}
			//add queue step item
			data := utils.Dictionary()
			data["amount"] = deposit_amount
			queueStepItem := &queue.QueueStepItemAddRequest{
				StrategyUser:  strategyUser,
				Step:          1,
				TransactionID: tx_hash,
				Data:          data,
				Name:          "UserDeposit-Approve",
			}
			_, err = handler.sv.QueueService.AddStepQueueItem(ctx, queueStepItem)
			if err != nil {
				log.Error("Add Step Queue Item: "+err.Error(), "ProcessEvent", data)
				return
			}
		}()
		return nil
	case "withdraw":
		//stop strategy and withdraw
		go func() {
			log.Info("User Stop & widhdraw Strategy", "ProcessEvent", data)
			//get strategyUser by wallet address and orchestrator address
			strategyUser, err := handler.sv.Repo.GetUserStrategy(ctx, wallet_address, orchestrator_address)
			if err != nil {
				log.Error("Get Strategy User By Wallet Address And Orchestrator Address: "+err.Error(), "ProcessEvent", data)
				return
			}
			if strategyUser == nil {
				log.Error("Strategy User is not found", "ProcessEvent", data)
				return
			}
			//push item to queue
			queueItem := &queue.QueueItemAddRequest{
				StrategyUser: strategyUser,
				IType:        "withdraw",
				Tx:           tx_hash,
			}
			err = handler.sv.QueueService.AddItemToQueue(ctx, queueItem)
			if err != nil {
				log.Error("Add Item To Queue: "+err.Error(), "ProcessEvent", data)
				return
			}
			//add queue step item
			queueStepItem := &queue.QueueStepItemAddRequest{
				StrategyUser:  strategyUser,
				Step:          1,
				TransactionID: tx_hash,
				Name:          "UserWithdraw",
			}
			_, err = handler.sv.QueueService.AddStepQueueItem(ctx, queueStepItem)
			if err != nil {
				log.Error("Add Step Queue Item: "+err.Error(), "ProcessEvent", data)
				return
			}
		}()
		return nil
	default:
		log.Warn("Event Type is not supported", "ProcessEvent", data)
	}
	return nil
}
func (handler *MainHandler) Run(ctx context.Context) {
	//run
	handler.sv.Run(ctx)
}
