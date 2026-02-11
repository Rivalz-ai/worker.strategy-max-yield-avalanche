package service

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"os"
	"strings"
	"time"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/dto"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/queue"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/service/protocol"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func (sv *MainService) Rebalance(ctx context.Context, userStrategy *dto.StrategyUser, strategyData *dto.Strategy, queueStepItem *queue.StrategyStepQueueItem) error {
	if userStrategy == nil {
		log.Error("User Strategy is nil", "Rebalance")
		return errors.New("userStrategy is nil")
	}
	if strategyData == nil {
		log.Error("Strategy Data is nil", "Rebalance")
		return errors.New("strategyData is nil")
	}
	fmt.Printf("queueStepItem: %v\n", queueStepItem)
	step := 0
	transactionID := ""
	data := make(map[string]interface{})
	var previousStepItemID, currentStepItemID primitive.ObjectID
	if queueStepItem != nil { //queue có item process bước trong queue
		step = queueStepItem.Step
		transactionID = queueStepItem.TransactionID //replace jobID
		data = queueStepItem.Data
		previousStepItemID = queueStepItem.ID
		currentStepItemID = queueStepItem.ID
	}

	var err error
	check_time_cooldown_is_ok := false
	logData := utils.Dictionary()
	logData["userStrategy"] = userStrategy
	logData["strategyData"] = strategyData
	counter := 0
	exist := false
	var queueItemReadRequest *queue.QueueItemAddRequest
	var request_step_1 *queue.QueueStepItemAddRequest
	var request_step_2 *queue.QueueStepItemAddRequest
	//var oldPool, newPool *dto.Pool
	var oldProtocol, newProtocol *protocol.Protocol
	var maxAPYPool float64
	var oldPoolAPY float64
	var LastTimeMove time.Time
	var amount string
	var amountBalance string
	var action *dto.StrategyAction
	var lastAction *dto.StrategyAction
	var ok bool
	var amout_big_int *big.Int
	var error_thirdweb error
	//get context data from data var
	if data != nil {
		if _, ok := data["oldPoolAddress"]; ok {
			oldPoolAddress := utils.ItoString(data["oldPoolAddress"])
			for _, protocol := range sv.Pools {
				if protocol.GetPoolAddress() == oldPoolAddress {
					oldProtocol = &protocol
					break
				}
			}
			if _, ok := data["oldPoolAPY"]; ok {
				oldPoolAPY, err = utils.ItoFloat64(data["oldPoolAPY"])
				if err != nil {
					log.Error("Get Old Pool APY: "+err.Error(), "Rebalance", logData)
					return err
				}
			}
		}
		if _, ok := data["newPoolAddress"]; ok {
			newPoolAddress := utils.ItoString(data["newPoolAddress"])
			for _, protocol := range sv.Pools {
				if protocol.GetPoolAddress() == newPoolAddress {
					newProtocol = &protocol
					break
				}
			}
			if _, ok := data["newPoolAPY"]; ok {
				maxAPYPool, err = utils.ItoFloat64(data["newPoolAPY"])
				if err != nil {
					log.Error("Get New Pool APY: "+err.Error(), "Rebalance", logData)
					return err
				}
			}
		}
	}
	env := os.Getenv("ENV")
	switch step {
	case 0:
		goto step_0
	case 1:
		goto step_1
	case 2:
		goto step_2

	default:
		return nil
	}
	//
step_0:
	transactionID = uuid.New().String()
	LastTimeMove = time.Now().UTC()
	lastAction, err = sv.Repo.GetLastActionInstanceMultiFilterAction(ctx, userStrategy, []string{"supply"})
	if err != nil {
		log.Error("Get Last Action: "+err.Error(), "Rebalance", logData)
		return err
	}
	if lastAction == nil {
		//ko thể có case này
		log.Warn("Last Action is nil, no need to continue, this is not possible", "Rebalance", logData)
		return nil
	} else {
		logData["lastAction"] = lastAction
		LastTimeMove = *lastAction.CreatedAt
	}
	env = os.Getenv("ENV")
	if env == "local" {
		check_time_cooldown_is_ok = true
	}
	if IsBeforeCooldown(LastTimeMove, sv.wk.ENVConfig.COOLDOWN_MOVE) {
		check_time_cooldown_is_ok = true
	}
	if !check_time_cooldown_is_ok {
		log.Info("Time Cooldown is less than "+utils.IntToS(sv.wk.ENVConfig.COOLDOWN_MOVE)+" minutes", "Rebalance", logData)
		return nil
	}
	//get APY average last hour
	fmt.Printf("lastAction: %v\n", lastAction)
	if lastAction != nil {
		actionData, err := utils.ItoDictionary(lastAction.Data)
		fmt.Printf("actionData: %v\n", actionData)
		if err != nil {
			log.Error("Get Action Data: "+err.Error(), "Rebalance", logData)
			return err
		}
		oldPoolAddress := utils.ItoString(actionData["poolAddress"])
		for _, protocol := range sv.Pools {
			if protocol.GetPoolAddress() == strings.ToLower(oldPoolAddress) {
				oldProtocol = &protocol
				break
			}
		}
	}
	maxAPYPool = 0.0
	//vẫn cover dc cho case withdraw fail -> success ở round trước
	for _, protocol := range sv.Pools {
		isGrant, err := sv.Repo.CheckUserGrantPermissionOnPool(ctx, userStrategy.WalletAddress, userStrategy.OrchestratorAddress, protocol.GetPoolAddress())
		if err != nil {
			log.Error("Check User Grant Permission On Pool: "+err.Error(), "Rebalance", protocol.GetPoolAddress()+"-"+protocol.GetName()+"-"+protocol.GetProtocol())
			return err
		}
		if !isGrant {
			log.Warn("User not grant permission on pool: "+protocol.GetPoolAddress()+"-"+protocol.GetName()+"-"+protocol.GetProtocol(), "Rebalance")
			continue
		}
		apy, err := protocol.GetAPY(ctx)
		if err != nil {
			log.Error("Get APR Average Last Hour: "+err.Error(), "Rebalance", logData)
			return err
		}
		fmt.Println(protocol.GetName(), protocol.GetPoolAddress(), "apy", apy)
		//cập nhật pool có apy lớn nhất
		if apy >= maxAPYPool {
			maxAPYPool = apy
			newProtocol = &protocol
		}
	}
	//
	fmt.Printf("maxAPYPool: %v %v\n", maxAPYPool, (*newProtocol).GetName())
	fmt.Printf("oldPoolAPY: %v %v\n", oldPoolAPY, (*oldProtocol).GetName())
	fmt.Printf("threshold move: %v\n", sv.wk.ENVConfig.THRESHOLD_MOVE)
	fmt.Printf("newPool: %v\n", (*newProtocol).GetName())
	//
	logData["oldPoolAddress"] = (*oldProtocol).GetPoolAddress()
	logData["oldProtocol"] = (*oldProtocol).GetName()
	logData["oldPoolAPY"] = oldPoolAPY
	logData["newPoolAddress"] = (*newProtocol).GetPoolAddress()
	logData["newProtocol"] = (*newProtocol).GetName()
	logData["newPoolAPY"] = maxAPYPool
	if (*newProtocol).GetPoolAddress() == (*oldProtocol).GetPoolAddress() && env != "local" {
		log.Info("you are in the same pool, no need to move", "MovingNewPool", logData)
		return nil
	}
	//
	if (*newProtocol).GetPoolAddress() == "" {
		log.Error("New Pool Address is empty, no need to move", "MovingNewPool", logData)
		return errors.New("pool address is empty")
	}

	//xét với old pool được cập nhật lại apy chứ ko phải apy thòi điểm deposit
	if maxAPYPool < oldPoolAPY+sv.wk.ENVConfig.THRESHOLD_MOVE && env != "local" {
		log.Info("Max APY Pool is less than old pool APY + threshold move, no need to move", "MovingNewPool", logData)
		return nil
	}
	//add data of step 0 to context for next step
	data["oldPoolAddress"] = (*oldProtocol).GetPoolAddress()
	data["oldProtocol"] = (*oldProtocol).GetName()
	data["oldPoolAPY"] = oldPoolAPY
	data["newPoolAddress"] = (*newProtocol).GetPoolAddress()
	data["newProtocol"] = (*newProtocol).GetName()
	data["newPoolAPY"] = maxAPYPool

	//ADD ITEM TO QUEUE (new tractionid), round kế sẽ pick bước 1 ra xử lý
	queueItemReadRequest = &queue.QueueItemAddRequest{
		StrategyUser: userStrategy,
		IType:        "rebalance",
		Tx:           transactionID,
		Data:         data,
	}
	err = sv.QueueService.AddItemToQueue(ctx, queueItemReadRequest)
	if err != nil {
		log.Error("Add Item To Queue: "+err.Error(), "Rebalance")
		return errors.New("add item to queue failed")
	}
	//ADD NEXT STEP TO QUEUE
	request_step_1 = &queue.QueueStepItemAddRequest{
		StrategyUser:  userStrategy,
		Step:          1,
		TransactionID: transactionID,
		Data:          data,
		Name:          "Rebalance-withdraw",
	}
	currentStepItemID, err = sv.QueueService.AddStepQueueItem(ctx, request_step_1)
	if err != nil {
		log.Error("Add Step Queue Item: "+err.Error(), "Rebalance", logData)
		return errors.New("add step queue item failed")
	}
	//ko chạy tiếp step 1, chỉ add vào queue, round kế sẽ xử lý, để giảm conclict nếu thực thi luôn, vì sau khi insert vào queue mà thực thi luôn thì có thể có user event đã insert vào queue
	// gây conflict thứ tự nếu có bước nào fail trong rebalance, worker run lại sẽ pick user event rước gây conflict
	return nil
step_1:
	/////decided to move to new pool
	//1. get amount in old Pool Address
	if oldProtocol == nil {
		log.Error("Old Protocol is nil, no need to continue", "Rebalance", logData)
		err2 := sv.QueueService.UpdateStepItemLogIDFromQueueByID(ctx, currentStepItemID, "Old Protocol is nil, no need to continue", nil)
		if err2 != nil {
			log.Error("Update Step Item Log ID: "+err2.Error(), "Rebalance", logData)
			//ko return error, vì đã có error từ get supplied balance
		}
		return errors.New("old protocol is nil")
	}
	if newProtocol == nil {
		log.Error("New Protocol is nil, no need to continue", "Rebalance", logData)
		err2 := sv.QueueService.UpdateStepItemLogIDFromQueueByID(ctx, currentStepItemID, "New Protocol is nil, no need to continue", nil)
		if err2 != nil {
			log.Error("Update Step Item Log ID: "+err2.Error(), "Rebalance", logData)
			//ko return error, vì đã có error từ get supplied balance
		}
		return errors.New("new protocol is nil")
	}
	amount, err = (*oldProtocol).GetSuppliedBalance(ctx, protocol.ProtocolIn{
		UserStrategy: userStrategy,
		StrategyData: strategyData,
		PoolAddress:  (*oldProtocol).GetPoolAddress(),
		JobId:        transactionID,
		ReferenceId:  currentStepItemID.Hex(),
		IsWorker:     true,
	})
	if err != nil {
		log.Error("Get Pool Balance: "+err.Error(), "Process", logData)
		err2 := sv.QueueService.UpdateStepItemLogIDFromQueueByID(ctx, currentStepItemID, "Get Pool Balance: "+err.Error(), nil)
		if err2 != nil {
			log.Error("Update Step Item Log ID: "+err2.Error(), "Rebalance", logData)
			//ko return error, vì đã có error từ get supplied balance
		}
		return err
	}
	fmt.Printf("Worker withdraw amount: %v\n", amount, userStrategy.WalletAddress, userStrategy.OrchestratorAddress)
	log.Info("Worker withdraw amount", "MovingNewPool", logData)
	amout_big_int, ok = big.NewInt(0).SetString(amount, 10)
	if !ok {
		log.Error("Convert Amount to Big Int: "+amount, "Rebalance", logData)
		err2 := sv.QueueService.UpdateStepItemLogIDFromQueueByID(ctx, currentStepItemID, "Convert Amount to Big Int: "+amount, nil)
		if err2 != nil {
			log.Error("Update Step Item Log ID: "+err2.Error(), "Rebalance", logData)
			//ko return error, vì đã có error từ get supplied balance
		}
		return errors.New("convert amount to big int failed")
	}
	if amout_big_int.Cmp(big.NewInt(0)) <= 0 {
		err2 := sv.QueueService.UpdateStepItemLogIDFromQueueByID(ctx, currentStepItemID, "Amount is less than or equal 0, no need to withdraw", nil)
		if err2 != nil {
			log.Error("Update Step Item Log ID: "+err2.Error(), "Rebalance", logData)
			//ko return error, vì đã có error từ get supplied balance
		}
		log.Error("Amount is less than or equal 0, no need to withdraw", "MovingNewPool", logData)
		return errors.New("amount is less than or equal 0")
	}
	fmt.Println("*********************MOVING TO NEW POOLD*****************************")
	logData["amount"] = amount
	log.Info("Moving to new Pool", "MovingNewPool", logData)
	//withdraw from old Pool Addres
	counter = 0
	exist = false
	error_thirdweb = nil
	for counter <= sv.wk.ENVConfig.NUM_RETRY && !exist {
		//withdraw from old Pool Address
		action, err = (*oldProtocol).Withdraw(ctx, protocol.ProtocolIn{
			UserStrategy: userStrategy,
			StrategyData: strategyData,
			Amount:       amount,
			Apy:          0,
			JobId:        transactionID,
			ReferenceId:  currentStepItemID.Hex(),
			IsWorker:     true,
			PoolAddress:  (*oldProtocol).GetPoolAddress(),
		})
		//
		if err != nil {
			log.Error("withdraw at "+utils.IntToS(counter)+" : "+err.Error(), "Rebalance", logData)
			error_thirdweb = err
			err2 := sv.QueueService.UpdateStepItemLogIDFromQueueByID(ctx, currentStepItemID, "withdraw: "+err.Error(), action)
			if err2 != nil {
				log.Error("Update Step Item Log ID: "+err2.Error(), "Rebalance", logData)
				//ko return error, vì đã có error từ transferUSDTtoEOA
			}
		} else {
			exist = true
		}
		counter++
		time.Sleep(1 * time.Second)
	}
	if !exist {
		log.Error("Withdraw end retry", "Rebalance", logData)
		if error_thirdweb != nil {
			return errors.New("THIRDWEB_ERROR: withdraw failed, " + error_thirdweb.Error())
		} else {
			return errors.New("THIRDWEB_ERROR: withdraw failed")
		}
	}
	//update agent stats
	err = sv.Repo.UpdateAgentStatsByWorkerWithdraw(ctx, userStrategy.WalletAddress, amount)
	if err != nil {
		log.Error("Update Agent Stats By Worker Withdraw: "+err.Error(), "Rebalance", logData)
		//return err
	}
	//ADD_NEXT_STEP TO QUEUE
	request_step_2 = &queue.QueueStepItemAddRequest{
		StrategyUser:  userStrategy,
		Step:          step + 1,
		TransactionID: transactionID,
		Data:          data,
		Name:          "Rebalance-deposit",
	}
	previousStepItemID = currentStepItemID
	currentStepItemID, err = sv.QueueService.AddStepQueueItem(ctx, request_step_2)
	if err != nil {
		log.Error("Add Step Queue Item: "+err.Error(), "Rebalance", logData)
		return errors.New("add step queue item failed")
	}
	//ENDSTEP xóa item trong step queue vì đã done
	err = sv.QueueService.DeleteStepItemFromQueueByID(ctx, previousStepItemID)
	if err != nil {
		log.Error("Delete Step Item From Queue: "+err.Error(), "Rebalance", logData)
		return errors.New("delete step item from queue failed")
	}
	step += 1 //increase step
step_2:
	//deposit to new Pool Address
	counter = 1
	exist = false
	//
	amountBalance, err = sv.GetBalanceOfERC20(ctx, userStrategy.OrchestratorAddress, sv.wk.ENVConfig.TOKEN_ADDRESS)
	if err != nil {
		log.Error("Get Balance Of ERC20: "+err.Error(), "Process", logData)
		return err
	}
	logData["amountBalance"] = amountBalance
	amountBalance_big_int, ok := big.NewInt(0).SetString(amountBalance, 10)
	if !ok {
		log.Error("Convert Amount Balance to Big Int: "+amountBalance, "Rebalance", logData)
		err2 := sv.QueueService.UpdateStepItemLogIDFromQueueByID(ctx, currentStepItemID, "Convert Amount Balance to Big Int: "+amountBalance, nil)
		if err2 != nil {
			log.Error("Update Step Item Log ID: "+err2.Error(), "Rebalance", logData)
			//ko return error, vì đã có error từ get supplied balance
		}
		return err
	}
	//so sánh amountBalance_big_int nếu <=0 thì trả lỗi
	if amountBalance_big_int.Cmp(big.NewInt(0)) <= 0 {
		log.Info("Balance Of ERC20 is 0, no need to deposit", "Rebalance", logData)
		err2 := sv.QueueService.UpdateStepItemLogIDFromQueueByID(ctx, currentStepItemID, "Balance Of ERC20 is 0, no need to deposit", nil)
		if err2 != nil {
			log.Error("Update Step Item Log ID: "+err2.Error(), "Rebalance", logData)
			//ko return error, vì đã có error từ get supplied balance
		}
		return errors.New("balance of ERC20 is 0")
	}
	//approve to new Pool Address, có thể pool dc add sau, user grant quyền sau. lần approve khi user deposit chưa có pool này.
	counter = 0
	exist = false
	error_thirdweb = nil
	for counter <= sv.wk.ENVConfig.NUM_RETRY && !exist {
		//approval to new Pool Address
		_, err := (*newProtocol).Approve(ctx, protocol.ProtocolIn{
			UserStrategy: userStrategy,
			StrategyData: strategyData,
			Amount:       amount,
			Apy:          maxAPYPool,
			JobId:        transactionID,
			ReferenceId:  "",
		})
		if err != nil {
			log.Error("Approve "+(*newProtocol).GetName()+"-"+(*newProtocol).GetProtocol()+": "+err.Error(), "Rebalance", logData)
			error_thirdweb = err
			err2 := sv.QueueService.UpdateStepItemLogIDFromQueueByID(ctx, currentStepItemID, "Approve "+(*newProtocol).GetName()+"-"+(*newProtocol).GetProtocol()+": "+err.Error(), nil)
			if err2 != nil {
				log.Error("Update Step Item From Queue: "+err2.Error(), "Rebalance")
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
		log.Error("Approve end retry", "Rebalance", logData)
		if error_thirdweb != nil {
			return errors.New("THIRDWEB_ERROR: approve failed, " + error_thirdweb.Error())
		} else {
			return errors.New("THIRDWEB_ERROR: approve failed")
		}
	}
	//supply
	counter = 0
	exist = false
	error_thirdweb = nil
	for counter <= sv.wk.ENVConfig.NUM_RETRY && !exist {
		action, err := (*newProtocol).Supply(ctx, protocol.ProtocolIn{
			UserStrategy: userStrategy,
			StrategyData: strategyData,
			Amount:       amountBalance,
			Apy:          maxAPYPool,
			JobId:        transactionID,
			ReferenceId:  currentStepItemID.Hex(),
			IsWorker:     true,
		})
		//
		if err != nil {
			log.Error("Deposit: "+err.Error(), "Rebalance", logData)
			error_thirdweb = err
			err2 := sv.QueueService.UpdateStepItemLogIDFromQueueByID(ctx, currentStepItemID, "deposit: "+err.Error(), action)
			if err2 != nil {
				log.Error("Update Step Item Log ID: "+err2.Error(), "Rebalance", logData)
				//ko return error, vì đã có error từ deposit
			}
		} else {
			exist = true
		}
		counter++
		time.Sleep(1 * time.Second)
	}
	if !exist {
		log.Error("Deposit end retry", "Rebalance", logData)
		if error_thirdweb != nil {
			return errors.New("THIRDWEB_ERROR: deposit failed, " + error_thirdweb.Error())
		} else {
			return errors.New("THIRDWEB_ERROR: deposit failed")
		}
	}
	//delete step item from step queue
	err = sv.QueueService.DeleteStepItemFromQueueByID(ctx, currentStepItemID)
	if err != nil {
		log.Error("Delete Step Item From Queue: "+err.Error(), "Rebalance", logData)
		return errors.New("delete step item from queue failed")
	}
	//delete item from queue
	err = sv.QueueService.DeleteItemFromQueueByTx(ctx, transactionID)
	if err != nil {
		log.Error("Delete Item From Queue: "+err.Error(), "Rebalance", logData)
		return errors.New("delete item from queue failed")
	}
	//
	err = sv.Repo.UpdateAgentStatsByWorkerSupply(ctx, userStrategy.WalletAddress, amountBalance)
	if err != nil {
		log.Error("Update Agent Stats By Worker Supply: "+err.Error(), "Rebalance", logData)
		//return errors.New("update agent stats by worker supply failed")
	}
	log.Info("Rebalance success", "Rebalance", logData)
	return nil
}
func IsBeforeCooldown(t time.Time, minutes int) bool {
	return t.Before(time.Now().UTC().Add(-1 * time.Duration(minutes) * time.Minute))
}
