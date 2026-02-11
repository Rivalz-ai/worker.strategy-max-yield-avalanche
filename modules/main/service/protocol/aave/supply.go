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
	utils "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func (p *Aave) Supply(ctx context.Context, input protocol.ProtocolIn) (*dto.StrategyAction, error) {
	key := p.Wk.ENVConfig.Key["supply_aave_"+p.Name]
	if key == "" {
		log.Error("Key is empty", "SupplyAave", "key supply_aave is empty")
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
	actionData["amount"] = input.Amount // amount mà user supply, ko phải amount để approve, lưu lại để retry cho lần sau nếu fail, vì bước deposit cần
	actionData["poolAddress"] = p.PoolAddress
	actionData["protocol"] = p.Protocol
	actionData["poolName"] = p.GetName()
	actionData["apy"] = input.Apy
	currentTime := time.Now().UTC()

	step, err := p.Repo.FindStep(ctx, input.UserStrategy.StrategyID, key)
	if err != nil {
		log.Error("Find Step: "+err.Error(), "SupplyAave", actionData)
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
		Action:         "supply",
		Title:          "Approve to " + p.Name,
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
		Description:    strings.Title(p.Protocol) + " " + p.Description,
		ChainId:        int(p.GetChainId()),
	}
	logData := utils.Dictionary()
	logData["jobId"] = input.JobId
	hexData := func(b []byte) string { return "0x" + hex.EncodeToString(b) }

	// Parse ABIs
	vaultParsed, err := abi.JSON(strings.NewReader(ABI))
	if err != nil {
		return nil, err
	}
	// Build deposit call data: deposit(amount, userAddress)
	amountBI := new(big.Int)
	if _, ok := amountBI.SetString(input.Amount, 10); !ok {
		log.Error("Set String Amount: "+input.Amount, "SupplyAave", logData)
		return nil, fmt.Errorf("invalid amount: %s", input.Amount)
	}
	depositData, err := vaultParsed.Pack("supply", common.HexToAddress(p.Wk.ENVConfig.TOKEN_ADDRESS), amountBI, common.HexToAddress(input.UserStrategy.OrchestratorAddress), uint16(0))
	if err != nil {
		log.Error("Pack Supply: "+err.Error(), "SupplyAave", logData)
		return nil, err
	}
	permReq := &tpb.UsePermissionRequest{
		OrchestratorAddress: strings.ToLower(input.UserStrategy.OrchestratorAddress),
		StrategyId:          input.UserStrategy.StrategyID,
		Target:              step.ActionTarget,
		CallData:            hexData(depositData),
		Value:               "0",
		ReferenceId:         input.ReferenceId,
		PermissionId:        step.PermissionActionId,
		ChainId:             int32(p.GetChainId()),
	}
	logData["req"] = permReq
	fmt.Println("call supply " + p.Name + " thirdweb")
	log.Info("call supply "+p.PoolAddress+" to "+p.PoolAddress+" contract", "SupplyAave", logData)
	//add timeout to context

	ctxTimeout, cancel := context.WithTimeout(ctx, p.Wk.ENVConfig.ClientTimeout)
	defer cancel()
	resp, err := twebClient.SVC.UsePermission(ctxTimeout, permReq)
	if err != nil {
		log.Error("Supply: "+err.Error(), "SupplyAave", logData)
		return nil, err
	}
	//
	actionHistory.TxHash = resp.TxHash
	err = p.Repo.AddActionInstance(ctx, *actionHistory)
	if err != nil {
		log.Error("Add Action Instance: "+err.Error(), "SupplyAave", logData)
		return nil, err
	}
	fmt.Println("supply " + p.PoolAddress + " success")
	return actionHistory, nil
}
