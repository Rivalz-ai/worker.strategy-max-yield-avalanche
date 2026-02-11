package aave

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
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/dto"
	protocol "github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/service/protocol"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func (p *Aave) Withdraw(ctx context.Context, input protocol.ProtocolIn) (*dto.StrategyAction, error) {
	key := p.Wk.ENVConfig.Key["withdraw_aave_"+p.Name]
	if key == "" {
		log.Error("Key is empty", "WithdrawAave", "key withdraw_aave is empty")
		return nil, errors.New("key is empty")
	}
	if input.UserStrategy == nil {
		return nil, errors.New("userStrategy is nil")
	}
	if input.StrategyData == nil {
		return nil, errors.New("strategyData is nil")
	}
	//preparing strategy action
	actionData := utils.Dictionary()
	actionData["amount"] = input.Amount // amount mà user withdraw, ko phải amount để approve, lưu lại để retry cho lần sau nếu fail, vì bước withdraw cần
	currentTime := time.Now().UTC()

	step, err := p.Repo.FindStep(ctx, input.UserStrategy.StrategyID, key)
	if err != nil {
		log.Error("Find Step: "+err.Error(), "WithdrawAave", actionData)
		return nil, err
	}
	assetList := []dto.AssetList{
		{
			AssetAddress: strings.ToLower(p.Wk.ENVConfig.TOKEN_ADDRESS),
			Amount:       input.Amount,
		},
	}
	actionId := primitive.NewObjectID()
	actionHistory := &dto.StrategyAction{
		ID:             actionId,
		WalletAddress:  input.UserStrategy.WalletAddress,
		Account:        input.UserStrategy.OrchestratorAddress,
		Action:         "withdraw",
		Title:          "Withdraw " + p.Name,
		StrategyID:     input.UserStrategy.StrategyID,
		Data:           actionData,
		CreatedAt:      &currentTime,
		UpdatedAt:      &currentTime,
		Status:         "success",
		IsDefiAgent:    false,
		JobId:          input.JobId,
		StepID:         step.ID.Hex(),
		IsWorkerAction: input.IsWorker,
		Key:            key,
		Protocol:       p.Protocol,
		Assets:         assetList,
		TransactionID:  input.JobId,
		ChainId:        int(p.GetChainId()),
	}
	logData := utils.Dictionary()
	logData["jobId"] = input.JobId
	//get supplied balance
	supplyBalance, err := p.GetSuppliedBalance(ctx, input)
	if err != nil {
		log.Error("Get Supplied Balance: "+err.Error(), "WithdrawAave", logData)
		return nil, err
	}

	// Convert supplyBalance string to *big.Int
	supplyBalanceBI := new(big.Int)
	if _, ok := supplyBalanceBI.SetString(supplyBalance, 10); !ok {
		log.Error("Invalid supply balance: "+supplyBalance, "WithdrawAave", logData)
		return nil, fmt.Errorf("invalid supply balance: %s", supplyBalance)
	}

	hexData := func(b []byte) string { return "0x" + hex.EncodeToString(b) }
	// Parse ABIs
	vaultParsed, err := abi.JSON(strings.NewReader(ABI))
	if err != nil {
		return nil, err
	}
	// Build withdraw call data: withdraw(asset, amount, to)
	withdrawData, err := vaultParsed.Pack("withdraw", common.HexToAddress(p.Wk.ENVConfig.TOKEN_ADDRESS), supplyBalanceBI, common.HexToAddress(input.UserStrategy.OrchestratorAddress))
	if err != nil {
		log.Error("Pack Withdraw: "+err.Error(), "WithdrawAave", logData)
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
		ChainId:             int32(p.GetChainId()),
	}
	logData["req"] = permReq
	fmt.Println("call withdraw " + p.Name + " thirdweb")
	log.Info("call withdraw "+p.PoolAddress+" to "+p.PoolAddress+" contract", "WithdrawAave", logData)
	//add timeout to context

	ctxTimeout, cancel := context.WithTimeout(ctx, p.Wk.ENVConfig.ClientTimeout)
	defer cancel()
	resp, err := twebClient.SVC.UsePermission(ctxTimeout, permReq)
	if err != nil {
		log.Error("Withdraw: "+err.Error(), "WithdrawAave", logData)
		return nil, err
	}
	//
	actionHistory.TxHash = resp.TxHash
	err = p.Repo.AddActionInstance(ctx, *actionHistory)
	if err != nil {
		log.Error("Add Action Instance: "+err.Error(), "WithdrawAave", logData)
		return nil, err
	}
	fmt.Println("withdraw " + p.PoolAddress + " success")
	return actionHistory, nil
}
