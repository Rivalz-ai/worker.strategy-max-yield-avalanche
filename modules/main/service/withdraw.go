package service

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"time"

	twebClient "github.com/KOPs-ai/proto/client/go/thridweb"
	tpb "github.com/KOPs-ai/proto/pb/go/thirdweb"
	strategyABI "github.com/Rivalz-ai/worker-strategy.max-yield-v2/define/abi"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/dto"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/queue"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/service/protocol"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func (sv *MainService) UserWithdraw(ctx context.Context, userStrategy *dto.StrategyUser, strategyData *dto.Strategy, queueStepItem *queue.StrategyStepQueueItem) error {

	if userStrategy == nil {
		log.Error("User Strategy is nil", "UserWithdraw")
		return errors.New("userStrategy is nil")
	}
	if strategyData == nil {
		log.Error("Strategy Data is nil", "UserWithdraw")
		return errors.New("strategyData is nil")
	}
	if queueStepItem == nil {
		log.Error("Queue Step Item is nil", "UserWithdraw")
		return errors.New("queueStepItem is nil")
	}
	step := queueStepItem.Step
	transactionID := queueStepItem.TransactionID //replace jobID
	var err error
	var request_step_2 *queue.QueueStepItemAddRequest
	var request_step_3 *queue.QueueStepItemAddRequest
	var amount_big_int *big.Int
	var ok bool
	var err_thridweb error
	var action *dto.StrategyAction
	var userPool protocol.Protocol
	var error_thirdweb error
	currentStepItemID := queueStepItem.ID
	previousStepItemID := queueStepItem.ID
	data := queueStepItem.Data
	if data == nil {
		data = utils.Dictionary()
	}
	//
	logData := utils.Dictionary()
	logData["userStrategy"] = userStrategy
	logData["strategyData"] = strategyData
	actionData := utils.Dictionary()
	currentPoolAddress := ""
	amount := ""
	counter := 0
	exist := false
	//lây action cuối kiểm tra có phải đã withdraw success nhưng fail ở transferToEOA ko
	lastAction, err := sv.Repo.GetLastActionInstanceMultiFilterAction(ctx, userStrategy, []string{"supply"})
	if err != nil {
		log.Error("Get Last Action: "+err.Error(), "UserWithdraw", logData)
		err2 := sv.QueueService.UpdateStepItemLogIDFromQueueByID(ctx, currentStepItemID, "transfer USDT to EOA: "+err.Error(), nil)
		if err2 != nil {
			log.Error("Update Step Item Log ID: "+err2.Error(), "UserWithdraw", logData)
			//ko return error, vì đã có error từ transferUSDTtoEOA
		}
		return err
	}
	if lastAction == nil {
		log.Error("Last Action is nil", "UserWithdraw", logData)
		err2 := sv.QueueService.UpdateStepItemLogIDFromQueueByID(ctx, currentStepItemID, "lastAction is nil", nil)
		if err2 != nil {
			log.Error("Update Step Item Log ID: "+err2.Error(), "UserWithdraw", logData)
			//ko return error, vì đã có error từ transferUSDTtoEOA
		}
		return errors.New("lastAction is nil")
	}
	actionData, err = utils.ItoDictionary(lastAction.Data)
	if err != nil {
		log.Error("Get Action Data: "+err.Error(), "UserWithdraw")
		return err
	}
	currentPoolAddress = utils.ItoString(actionData["poolAddress"])
	for _, pool := range sv.Pools {
		if pool.GetPoolAddress() == strings.ToLower(currentPoolAddress) {
			userPool = pool
			break
		}
	}
	fmt.Println("currentPool: ", userPool.GetName())

	switch step {
	case 1:
		//no need to jump, execute from begining
	case 2:
		goto step_2
	case 3:
		goto step_3
	default:
		return nil
	}

	//step 1
	amount, err = userPool.GetSuppliedBalance(ctx, protocol.ProtocolIn{
		UserStrategy: userStrategy,
		StrategyData: strategyData,
		JobId:        transactionID,
		ReferenceId:  currentStepItemID.Hex(),
		IsWorker:     false,
		PoolAddress:  userPool.GetPoolAddress(),
	})
	if err != nil {
		log.Error("Get User Balance In Pool: "+err.Error(), "UserWithdraw")
		return err
	}
	fmt.Printf("withdraw amount: %v\n", amount)
	//return nil
	if utils.StringToFloat64(amount) <= 0 {
		log.Error("User Balance In Pool is less than or equal 0", "UserWithdraw")
		return errors.New("user balance in pool is less than 0")
	}
	counter = 1
	exist = false
	error_thirdweb = nil
	for counter <= sv.wk.ENVConfig.NUM_RETRY && !exist {
		//withdraw from old Pool Address
		action, err := userPool.Withdraw(ctx, protocol.ProtocolIn{
			UserStrategy: userStrategy,
			StrategyData: strategyData,
			Amount:       amount,
			Apy:          0,
			JobId:        transactionID,
			ReferenceId:  currentStepItemID.Hex(),
			IsWorker:     false,
			PoolAddress:  userPool.GetPoolAddress(),
		})
		//
		if err != nil {
			error_thirdweb = err
			log.Error("withdraw at "+utils.IntToS(counter)+" : "+err.Error(), "UserWithdraw")
			err2 := sv.QueueService.UpdateStepItemLogIDFromQueueByID(ctx, currentStepItemID, "withdraw: "+err.Error(), action)
			if err2 != nil {
				log.Error("Update Step Item Log ID: "+err2.Error(), "UserWithdraw", logData)
				//ko return error, vì đã có error từ transferUSDTtoEOA
			}
		} else {
			exist = true
		}
		counter++
		time.Sleep(1 * time.Second)
	}
	if !exist {
		log.Error("Withdraw end retry", "UserWithdraw", userStrategy)
		if error_thirdweb != nil {
			return errors.New("THIRDWEB_ERROR: withdraw failed, " + error_thirdweb.Error())
		} else {
			return errors.New("THIRDWEB_ERROR: withdraw failed")
		}
	}

	log.Info("UserWithdraw to smart account sucess, withdraw to EOA for now...", "UserWithdraw", transactionID)
	//ADD_NEXT_STEP TO QUEUE
	request_step_2 = &queue.QueueStepItemAddRequest{
		StrategyUser:  userStrategy,
		Step:          step + 1,
		TransactionID: transactionID,
		Data:          data,
		Name:          "UserWithdraw-CollectFee",
	}
	previousStepItemID = currentStepItemID
	currentStepItemID, err = sv.QueueService.AddStepQueueItem(ctx, request_step_2)
	if err != nil {
		log.Error("Add Step Queue Item: "+err.Error(), "UserWithdraw", logData)
		return errors.New("add step queue item failed")
	}
	//ENDSTEP xóa item trong step queue vì đã done
	err = sv.QueueService.DeleteStepItemFromQueueByID(ctx, previousStepItemID)
	if err != nil {
		log.Error("Delete Step Item From Queue: "+err.Error(), "UserWithdraw", logData)
		return errors.New("delete step item from queue failed")
	}
	step += 1 //increase step

step_2:
	//collect fee if fee>threshold
	amount, err = sv.GetBalanceOfERC20(ctx, userStrategy.OrchestratorAddress, sv.wk.ENVConfig.TOKEN_ADDRESS)
	if err != nil {
		log.Error("Get Balance Of ERC20: "+err.Error(), "UserWithdraw", transactionID)
		err2 := sv.QueueService.UpdateStepItemLogIDFromQueueByID(ctx, currentStepItemID, "get balance of orchestrator address: "+err.Error(), nil)
		if err2 != nil {
			log.Error("Update Step Item Log ID: "+err2.Error(), "UserWithdraw", logData)
			//ko return error, vì đã có error từ get balance of orchestrator address
		}
		return err
	}

	//check balance of token is greater than 0
	amount_big_int, ok = big.NewInt(0).SetString(amount, 10)
	if !ok {
		log.Error("Convert Balance Token to Big Int: "+amount, "UserWithdraw", logData)
		return errors.New("convert balance token to big int failed")
	}
	if amount_big_int.Cmp(big.NewInt(0)) <= 0 {
		log.Error("Balance Of Token is 0, no need to withdraw to EOA", "UserWithdraw", logData)
		return errors.New("balance of token is 0")
	}
	counter = 0
	exist = false
	err_thridweb = nil
	for counter <= sv.wk.ENVConfig.NUM_RETRY && !exist {
		err = sv.CollectFee(ctx, protocol.ProtocolIn{
			UserStrategy: userStrategy,
			StrategyData: strategyData,
			Amount:       amount,
			Apy:          0,
			JobId:        transactionID,
			ReferenceId:  currentStepItemID.Hex(),
			IsWorker:     false,
			// ChainId:      userPool.GetChainId(),
		})
		if err != nil {
			err_thridweb = err
			log.Error("Transfer at "+utils.IntToS(counter)+" : "+err.Error(), "UserWithdraw", logData)
			err2 := sv.QueueService.UpdateStepItemLogIDFromQueueByID(ctx, currentStepItemID, "collect Fee: "+err.Error(), action)
			if err2 != nil {
				log.Error("Update Step Item Log ID: "+err2.Error(), "UserWithdraw", logData)
				//ko return error, vì đã có error từ transferETHtoEOA
			}
		} else {
			exist = true
		}
		counter++
		time.Sleep(1 * time.Second)
	}
	if !exist {
		log.Error("Collect Fee retry"+err.Error(), "UserWithdraw", logData)
		if err_thridweb != nil {
			return errors.New("THIRDWEB_ERROR: collect fee failed: " + err_thridweb.Error())
		}
		return errors.New("THIRDWEB_ERROR: wcollect fee failed")
	}
	//
	//
	//ADD_NEXT_STEP TO QUEUE
	request_step_3 = &queue.QueueStepItemAddRequest{
		StrategyUser:  userStrategy,
		Step:          step + 1,
		TransactionID: transactionID,
		Data:          data,
		Name:          "UserWithdraw-TransferToEOA",
	}
	previousStepItemID = currentStepItemID
	currentStepItemID, err = sv.QueueService.AddStepQueueItem(ctx, request_step_3)
	if err != nil {
		log.Error("Add Step Queue Item: "+err.Error(), "UserWithdraw", logData)
		return errors.New("add step queue item failed")
	}
	//ENDSTEP xóa item trong step queue vì đã done
	err = sv.QueueService.DeleteStepItemFromQueueByID(ctx, previousStepItemID)
	if err != nil {
		log.Error("Delete Step Item From Queue: "+err.Error(), "UserWithdraw", logData)
		return errors.New("delete step item from queue failed")
	}
	step += 1 //increase step

step_3:
	//get balance of orchestrator address
	//get all amunt in smart account
	amount, err = sv.GetBalanceOfERC20(ctx, userStrategy.OrchestratorAddress, sv.wk.ENVConfig.TOKEN_ADDRESS)
	if err != nil {
		log.Error("Get Balance Of ERC20: "+err.Error(), "UserWithdraw", transactionID)
		err2 := sv.QueueService.UpdateStepItemLogIDFromQueueByID(ctx, currentStepItemID, "get balance of orchestrator address: "+err.Error(), nil)
		if err2 != nil {
			log.Error("Update Step Item Log ID: "+err2.Error(), "UserWithdraw", logData)
			//ko return error, vì đã có error từ get balance of orchestrator address
		}
		return err
	}
	counter = 1
	exist = false
	error_thirdweb = nil
	for counter <= sv.wk.ENVConfig.NUM_RETRY && !exist {
		action, err = sv.WithdrawToEOA(ctx, protocol.ProtocolIn{
			UserStrategy: userStrategy,
			StrategyData: strategyData,
			Amount:       amount,
			Apy:          0,
			JobId:        transactionID,
			ReferenceId:  currentStepItemID.Hex(),
			IsWorker:     false,
		})
		//
		if err != nil {
			error_thirdweb = err
			log.Error("Transfer at "+utils.IntToS(counter)+" : "+err.Error(), "UserWithdraw", logData)
			err2 := sv.QueueService.UpdateStepItemLogIDFromQueueByID(ctx, currentStepItemID, "transfer USDT to EOA: "+err.Error(), action)
			if err2 != nil {
				log.Error("Update Step Item Log ID: "+err2.Error(), "UserWithdraw", logData)
				//ko return error, vì đã có error từ transferUSDTtoEOA
			}
		} else {
			exist = true
		}
		counter++
		time.Sleep(1 * time.Second)
	}
	if !exist {
		log.Error("Withdraw To EOA end retry"+err.Error(), "UserWithdraw", logData)
		if error_thirdweb != nil {
			return errors.New("THIRDWEB_ERROR: withdraw to EOA failed, " + error_thirdweb.Error())
		} else {
			return errors.New("THIRDWEB_ERROR: withdraw to EOA failed")
		}
	}
	//update agent stats
	err = sv.Repo.UpdateAgentStatsByUserWithdraw(ctx, userStrategy.WalletAddress, amount)
	if err != nil {
		log.Error("Update Agent Stats By User Withdraw: "+err.Error(), "UserWithdraw", logData)
		//return err
	}
	//inctive strategy user
	err = sv.Repo.UpdatetrategyUserStatus(ctx, userStrategy.StrategyID, userStrategy.WalletAddress, "inActive")
	if err != nil {
		log.Error("Update Strategy User Status: "+err.Error(), "UserWithdraw", logData)
		return err
	}
	//update event status to success
	err = sv.Repo.UpdateEventStatusByID(ctx, transactionID, "sucess", "")
	if err != nil {
		log.Error("Update Event Status: "+err.Error(), "UserWithdraw", logData)
		return err
	}
	//delete all item from queue by user => sẽ không có item nào để thực hiện
	err = sv.QueueService.DeleteAllItemFromQueueByUser(ctx, userStrategy.StrategyID, userStrategy.WalletAddress, userStrategy.OrchestratorAddress)
	if err != nil {
		log.Error("Delete All Item From Queue By User: "+err.Error(), "UserWithdraw", logData)
		return err
	}
	//delete all step item from queue by user => sẽ không có item nào để thực hiện
	err = sv.QueueService.DeleteAllStepItemFromQueueByUser(ctx, userStrategy.StrategyID, userStrategy.WalletAddress, userStrategy.OrchestratorAddress)
	if err != nil {
		log.Error("Delete All Step Item From Queue By User: "+err.Error(), "UserWithdraw", logData)
		return err
	}
	//log success
	log.Info("UserWithdraw success", "UserWithdraw", logData)
	return nil
}

func (sv *MainService) WithdrawToEOA(ctx context.Context, input protocol.ProtocolIn) (*dto.StrategyAction, error) {
	key := sv.wk.ENVConfig.Key["transferToOwner"]
	if key == "" {
		log.Error("Key [transferToOwner] is empty", "WithdrawToEOA", input.UserStrategy)
		return nil, errors.New("key is empty")
	}
	if input.UserStrategy == nil {
		return nil, errors.New("userStrategy is nil")
	}
	if input.StrategyData == nil {
		return nil, errors.New("strategyData is nil")
	}
	//
	actionData := utils.Dictionary()
	actionData["amount"] = input.Amount
	actionData["assetAddress"] = strings.ToLower(sv.wk.ENVConfig.TOKEN_ADDRESS)
	actionData["apy"] = 0
	currentTime := time.Now().UTC()
	//preparing strategy action

	step, err := sv.Repo.FindStep(ctx, input.UserStrategy.StrategyID, key)
	if err != nil {
		log.Error("Find Step: "+err.Error(), "WithdrawToEOA", input.StrategyData)
		return nil, err
	}
	assets := []dto.AssetList{
		{
			AssetAddress: strings.ToLower(sv.wk.ENVConfig.TOKEN_ADDRESS),
			Amount:       input.Amount,
		},
	}
	actionId := primitive.NewObjectID()
	actionHistory := dto.StrategyAction{
		ID:             actionId,
		WalletAddress:  strings.ToLower(input.UserStrategy.WalletAddress),
		Account:        strings.ToLower(input.UserStrategy.OrchestratorAddress),
		Action:         "transferToOwner",
		Title:          "Transfer " + input.Amount + " to EOA",
		StrategyID:     input.UserStrategy.StrategyID,
		Data:           actionData,
		CreatedAt:      &currentTime,
		UpdatedAt:      &currentTime,
		Status:         "success",
		IsDefiAgent:    false,
		StepID:         step.ID.Hex(),
		IsWorkerAction: false,
		Assets:         assets,
		Key:            key,
		TransactionID:  input.JobId,
		JobId:          input.JobId,
		ChainId:        int(sv.wk.ENVConfig.ChainId),
	}
	logData := utils.Dictionary()
	logData["jobId"] = input.JobId
	hexData := func(b []byte) string { return "0x" + hex.EncodeToString(b) }
	// Parse ABIs
	erc20Parsed, err := abi.JSON(strings.NewReader(strategyABI.ERC20ABI))
	if err != nil {
		return nil, err
	}
	// Build withdraw call data: withdraw(amount, userAddress)
	amountBI := new(big.Int)
	if _, ok := amountBI.SetString(input.Amount, 10); !ok {
		return nil, fmt.Errorf("invalid amount: %s", input.Amount)
	}
	withdrawData, err := erc20Parsed.Pack("transfer", common.HexToAddress(input.UserStrategy.WalletAddress), amountBI)
	if err != nil {
		return nil, err
	}
	permReq := &tpb.UsePermissionRequest{
		OrchestratorAddress: strings.ToLower(input.UserStrategy.OrchestratorAddress),
		StrategyId:          input.UserStrategy.StrategyID,
		Target:              step.ActionTarget,
		CallData:            hexData(withdrawData),
		Value:               "0",
		ReferenceId:         input.ReferenceId,
		PermissionId:        step.PermissionActionId,
		ChainId:             int32(sv.wk.ENVConfig.ChainId),
	}
	logData["req"] = permReq
	fmt.Println("call withdrawToEOA " + sv.wk.ENVConfig.TOKEN_ADDRESS + " thirdweb")
	log.Info("call withdrawToEOA "+sv.wk.ENVConfig.TOKEN_ADDRESS+" to "+sv.wk.ENVConfig.TOKEN_ADDRESS+" contract", "WithdrawToEOA", logData)
	//add timeout to context
	ctxTimeout, cancel := context.WithTimeout(ctx, sv.wk.ENVConfig.ClientTimeout)
	defer cancel()
	resp, err := twebClient.SVC.UsePermission(ctxTimeout, permReq)
	if err != nil {
		log.Error("WithdrawToEOA: "+err.Error(), "WithdrawToEOA", logData)
		return nil, err
	}
	//
	actionHistory.TxHash = resp.TxHash
	err = sv.Repo.AddActionInstance(ctx, actionHistory)
	if err != nil {
		log.Error("Add Action Instance: "+err.Error(), "WithdrawToEOA", logData)
		return nil, err
	}
	fmt.Println("withdrawToEOA " + sv.wk.ENVConfig.TOKEN_ADDRESS + " success")
	return &actionHistory, nil
}
