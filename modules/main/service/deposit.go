package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/dto"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/queue"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/service/protocol"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
)

// user có thể deposit nhiều lần, tìm pool hiện tại user đang đầu tư đầu tư tiếp, trường hợp lần đầu thì deposit vào pool có apy cao nhất
func (sv *MainService) UserDeposit(ctx context.Context, strategyUser *dto.StrategyUser, strategyData *dto.Strategy, queueStepItem *queue.StrategyStepQueueItem) error {
	if strategyUser == nil {
		return errors.New("strategyUser is nil")
	}
	if strategyData == nil {
		return errors.New("strategyData is nil")
	}
	step := queueStepItem.Step
	transactionID := queueStepItem.TransactionID
	data := queueStepItem.Data
	currentStepItemID := queueStepItem.ID
	//khi cần có thể dùng các data trong Action để lấy data trước đó của bước fail, action được set vào queueStepItem khi thực hiện action bị fail
	//nếu success qua nhiều bước thì data bước kế được giữ từ bước trước
	//queueAction := queueStepItem.Action
	//actionData := utils.Dictionary()
	amount := utils.ItoString(data["amount"])
	if amount == "" {
		log.Error("Amount is empty", "UserDeposit")
		return errors.New("amount is empty")
	}
	//
	counter := 1
	exist := false
	logData := utils.Dictionary()
	logData["userStrategy"] = strategyUser
	logData["step"] = step
	//
	lastAction, err := sv.Repo.GetLastActionInstanceByAction(ctx, strategyUser, "supply")
	if err != nil {
		log.Error("Get Last Action: "+err.Error(), "UserDeposit")
		return err
	}
	maxAPYPool := 0.0
	var useProtocol protocol.Protocol
	if lastAction == nil { //lần đầu
		//
		for _, p := range sv.Pools {
			isGrant, err := sv.Repo.CheckUserGrantPermissionOnPool(ctx, strategyUser.WalletAddress, strategyUser.OrchestratorAddress, p.GetPoolAddress())
			if err != nil {
				log.Error("Check User Grant Permission On Pool: "+err.Error(), "UserDeposit", p.GetPoolAddress()+"-"+p.GetName()+"-"+p.GetProtocol())
				return err
			}
			if !isGrant {
				log.Warn("User not grant permission on pool: "+p.GetPoolAddress()+"-"+p.GetName()+"-"+p.GetProtocol(), "UserDeposit")
				continue
			}
			apy, err := p.GetAPY(ctx)
			if err != nil {
				log.Error("Get APR Average Last Hour: "+err.Error(), "UserDeposit", logData)
				//update queue step item
				err2 := sv.QueueService.UpdateStepItemLogIDFromQueueByID(ctx, currentStepItemID, "Get APR Average Last Hour: "+err.Error(), nil)
				if err2 != nil {
					log.Error("Update Step Item From Queue: "+err2.Error(), "UserDeposit")
					//return err
				}
				return err
			}
			fmt.Printf("pool: %+v, apy: %+v\n", p.GetName(), apy)
			if apy >= maxAPYPool {
				maxAPYPool = apy
				useProtocol = p
			}
		}
	} else { //tìm pool đang đầu tư
		actionData, err := utils.ItoDictionary(lastAction.Data)
		if err != nil {
			log.Error("Get Action Data: "+err.Error(), "UserDeposit")
			return err
		}
		poolAddress := utils.ItoString(actionData["poolAddress"])
		//find protocol by pool address
		for _, protocol := range sv.Pools {
			if protocol.GetPoolAddress() == poolAddress {
				useProtocol = protocol
				break
			}
		}
		if actionData["apy"] != nil {
			maxAPYPool, err = utils.ItoFloat64(actionData["apy"])
			if err != nil {
				log.Error("Get Action Data: "+err.Error(), "UserDeposit")
				return err
			}
		}
	}
	//aproval for all
	for _, p := range sv.Pools {
		isGrant, err := sv.Repo.CheckUserGrantPermissionOnPool(ctx, strategyUser.WalletAddress, strategyUser.OrchestratorAddress, p.GetPoolAddress())
		if err != nil {
			log.Error("Check User Grant Permission On Pool: "+err.Error(), "UserDeposit", p.GetPoolAddress()+"-"+p.GetName()+"-"+p.GetProtocol())
			return err
		}
		if !isGrant {
			log.Warn("User not grant permission on pool: "+p.GetPoolAddress()+"-"+p.GetName()+"-"+p.GetProtocol(), "UserDeposit")
			continue
		}
		//approval usdt
		counter = 1
		exist = false
		var err_thirdweb error
		for counter <= sv.wk.ENVConfig.NUM_RETRY && !exist {
			//approval to new Pool Address
			_, err := p.Approve(ctx, protocol.ProtocolIn{
				UserStrategy: strategyUser,
				StrategyData: strategyData,
				Amount:       amount,
				Apy:          maxAPYPool,
				JobId:        transactionID,
				ReferenceId:  "",
			})
			if err != nil {
				err_thirdweb = err
				log.Error("Approve "+p.GetName()+"-"+p.GetProtocol()+": "+err.Error(), "UserDeposit", logData)
				err2 := sv.QueueService.UpdateStepItemLogIDFromQueueByID(ctx, currentStepItemID, "Approve "+p.GetName()+"-"+p.GetProtocol()+": "+err.Error(), nil)
				if err2 != nil {
					log.Error("Update Step Item From Queue: "+err2.Error(), "UserDeposit")
					//return err
				}
				//return err
			} else {
				exist = true
			}
			counter++
			time.Sleep(1 * time.Second)
		}
		if !exist {
			log.Error("Approve end retry", "UserDeposit", strategyUser)
			if err_thirdweb != nil {
				return errors.New("THIRDWEB_ERROR: approve failed, " + err_thirdweb.Error())
			} else {
				return errors.New("THIRDWEB_ERROR: approve failed")
			}
		}
	}

	fmt.Printf("userDeposit to Protocol: %+v, amount: %+v, maxAPYPool: %+v\n", useProtocol, amount, maxAPYPool)
	//deposit
	counter = 0
	exist = false
	var err_thirdweb error
	for counter <= sv.wk.ENVConfig.NUM_RETRY && !exist {
		//deposit to new Pool Address
		_, err = useProtocol.Supply(ctx, protocol.ProtocolIn{
			UserStrategy: strategyUser,
			StrategyData: strategyData,
			Amount:       amount,
			Apy:          maxAPYPool,
			JobId:        transactionID,
			ReferenceId:  currentStepItemID.Hex(),
			IsWorker:     false,
		})
		//
		if err != nil {
			err_thirdweb = err
			log.Error("Deposit at "+utils.IntToS(counter)+" : "+err.Error(), "Process", strategyUser)
			//update queue step item
			err2 := sv.QueueService.UpdateStepItemLogIDFromQueueByID(ctx, currentStepItemID, "Deposit: "+err.Error(), nil)
			if err2 != nil {
				log.Error("Update Step Item From Queue: "+err2.Error(), "UserDeposit")
				//return err
			}
		} else {
			exist = true
		}
		counter++
		time.Sleep(1 * time.Second)
	}
	if !exist {
		log.Error("Deposit end retry", "UserDeposit", strategyUser)
		if err_thirdweb != nil {
			return errors.New("THIRDWEB_ERROR: deposit failed, " + err_thirdweb.Error())
		} else {
			return errors.New("THIRDWEB_ERROR: deposit failed")
		}
	}
	//
	//delete item from step queue
	err = sv.QueueService.DeleteStepItemFromQueueByID(ctx, currentStepItemID)
	if err != nil {
		log.Error("Delete Step Item From Queue: "+err.Error(), "UserDeposit")
		return err
	}
	//delete item from queue
	err = sv.QueueService.DeleteItemFromQueueByTx(ctx, transactionID)
	if err != nil {
		log.Error("Delete Step Item From Queue: "+err.Error(), "UserDeposit")
		return err
	}
	err = sv.Repo.UpdateEventStatusByID(ctx, transactionID, "success", "") //stop worker
	if err != nil {
		log.Error("Update Event Status: "+err.Error(), "UserDeposit", logData)
		return err
	}
	//
	err = sv.Repo.UpdateAgentStatsByUserSupply(ctx, strategyUser.WalletAddress, amount)
	if err != nil {
		log.Error("Update Agent Stats By User Supply: "+err.Error(), "UserDeposit", logData)
		//return err
	}
	//
	log.Info("UserDeposit success", "UserDeposit", transactionID)
	return nil
}
