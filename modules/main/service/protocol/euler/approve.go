package euler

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
	protocol "github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/service/protocol"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

// approve usdt for position manager
func (p *Euler) Approve(ctx context.Context, input protocol.ProtocolIn) (*dto.StrategyAction, error) {
	key := p.Wk.ENVConfig.Key["approve_euler_"+p.Name]
	if key == "" {
		log.Error("Key is empty", "ApproveEuler", "key approve_euler is empty")
		return nil, errors.New("key is empty")
	}
	if input.UserStrategy == nil {
		return nil, errors.New("userStrategy is nil")
	}
	if input.StrategyData == nil {
		return nil, errors.New("strategyData is nil")
	}
	//get lastaction, kiểm tra nếu đã approveUSDT rồi thì ko cần approve nữa
	lastAction, err := p.Repo.GetLastActionInstance(ctx, input.UserStrategy, key)
	if err != nil {
		log.Error("Get Last Action: "+err.Error(), "ApproveEuler", input.UserStrategy)
		return nil, err
	}
	if lastAction != nil {
		log.Info("Approve "+p.Name+" already approved, ignore", "ApproveEuler", input.UserStrategy)
		return nil, nil
	}

	//preparing strategy action
	actionData := utils.Dictionary()
	actionData["amount"] = input.Amount // amount mà user supply, ko phải amount để approve, lưu lại để retry cho lần sau nếu fail, vì bước deposit cần
	currentTime := time.Now().UTC()

	step, err := p.Repo.FindStep(ctx, input.UserStrategy.StrategyID, key)
	if err != nil {
		log.Error("Find Step: "+err.Error(), "ApproveEuler", actionData)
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
		Action:         "approve",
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
		ChainId:        int(p.GetChainId()),
	}
	logData := utils.Dictionary()
	logData["jobId"] = input.JobId
	hexData := func(b []byte) string { return "0x" + hex.EncodeToString(b) }

	// Parse ERC20 ABI
	erc20Parsed, err := abi.JSON(strings.NewReader(strategyABI.ERC20ABI))
	if err != nil {
		return nil, err
	}

	// Build approve call (approve(PRJX_SwapRouter, MaxUint256)) => approve cho PRJX_SwapRouter đi swap từ usdt sang usdc
	maxUint256 := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 256), big.NewInt(1))
	approveData, err := erc20Parsed.Pack("approve", common.HexToAddress(strings.ToLower(p.PoolAddress)), maxUint256)

	permReq := &tpb.UsePermissionRequest{
		OrchestratorAddress: strings.ToLower(input.UserStrategy.OrchestratorAddress),
		StrategyId:          input.UserStrategy.StrategyID,
		Target:              step.ActionTarget,
		CallData:            hexData(approveData),
		Value:               "0",
		ReferenceId:         "", //ko cần cập nhật, các loại approve sẽ call nhiều lận dc ko lỗi, với lại đã có check nếu db có rồi ko call
		PermissionId:        step.PermissionActionId,
		ChainId:             int32(p.GetChainId()),
	}
	logData["req"] = permReq
	fmt.Println("call approve " + p.Name + " thirdweb")
	log.Info("call approve "+p.PoolAddress+" to "+p.PoolAddress+" contract", "ApproveEuler", logData)
	//add timeout to context

	ctxTimeout, cancel := context.WithTimeout(ctx, p.Wk.ENVConfig.ClientTimeout)
	defer cancel()
	resp, err := twebClient.SVC.UsePermission(ctxTimeout, permReq)
	if err != nil {
		log.Error("Approve: "+err.Error(), "ApproveEuler", logData)
		return nil, err
	}
	//
	actionHistory.TxHash = resp.TxHash
	err = p.Repo.AddActionInstance(ctx, *actionHistory)
	if err != nil {
		log.Error("Add Action Instance: "+err.Error(), "ApproveEuler", logData)
		return nil, err
	}
	fmt.Println("approve " + p.PoolAddress + " success")
	return actionHistory, nil
}
