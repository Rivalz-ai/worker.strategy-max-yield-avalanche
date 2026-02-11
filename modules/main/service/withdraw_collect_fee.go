package service

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strings"

	twebClient "github.com/KOPs-ai/proto/client/go/thridweb"
	tpb "github.com/KOPs-ai/proto/pb/go/thirdweb"
	strategyABI "github.com/Rivalz-ai/worker-strategy.max-yield-v2/define/abi"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/service/protocol"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
)

func (sv *MainService) CollectFee(ctx context.Context, input protocol.ProtocolIn) error {
	key := sv.wk.ENVConfig.Key["transferToOwner"]
	if key == "" {
		log.Error("Key [transferToOwner] is empty", "CollectFee", input.UserStrategy)
		return errors.New("key is empty")
	}
	if input.UserStrategy == nil {
		return errors.New("userStrategy is nil")
	}
	if input.StrategyData == nil {
		return errors.New("strategyData is nil")
	}
	logData := utils.Dictionary()
	logData["input"] = input
	//fint agent stats để lấy totalSupplyAmount
	agentStats, err := sv.Repo.FindAgentStats(ctx, input.UserStrategy.WalletAddress)
	if err != nil {
		log.Error("Find Agent Stats: "+err.Error(), "CollectFee", logData)
		return err
	}
	if agentStats == nil {
		log.Error("Agent Stats is nil", "CollectFee", logData)
		return errors.New("agent stats is nil")
	}
	collectAmount := 0.0
	//hệ 10 -> float64
	totalSupllyAmount := agentStats.TotalSupplyAmmount
	//convert input.Amount số dư hiện tại sang hệ 10
	currentAmountInDecimal, err := sv.Repo.ConvertNumberToDecimal(input.Amount, sv.wk.ENVConfig.AssetDecimal)
	if err != nil {
		log.Error("Convert Number To Decimal: "+err.Error(), "CollectFee", logData)
		return err
	}
	//convert threshold to decimal
	thresholdInDecimal, err := sv.Repo.ConvertNumberToDecimal(sv.wk.ExtendConfig.ThresholdCollectFee, sv.wk.ENVConfig.AssetDecimal)
	if err != nil {
		log.Error("Convert Number To Decimal: "+err.Error(), "CollectFee", logData)
		return err
	}
	//collect fee rate
	collectFeeRate := sv.wk.ExtendConfig.CollectFeeRate / 100
	//collect fee rate = 15 => this means 15% of the difference between currentAmountInDecimal and totalSupllyAmount will be collected
	//nếu currentAmountInDecimal - totalSupllyAmount > thresholdInDecimal thì collectAmount = (currentAmountInDecimal - totalSupllyAmount) * collectFeeRate	-> collectAmount = (currentAmountInDecimal - totalSupllyAmount - thresholdInDecimal) * 0.15
	if currentAmountInDecimal-totalSupllyAmount > thresholdInDecimal {
		collectAmount = (currentAmountInDecimal - totalSupllyAmount) * collectFeeRate
	}

	//nếu collectAmount<0 return
	if collectAmount < 0 {
		log.Warn("Collect Amount is less than 0", "CollectFee", logData)
		return nil
	}
	//preparing strategy action
	step, err := sv.Repo.FindStep(ctx, input.UserStrategy.StrategyID, key)
	if err != nil {
		log.Error("Find Step: "+err.Error(), "CollectFee", logData)
		return err
	}
	//convert collectAmount to chain number ex: 10 in decimal => chain number =10 * 10^18
	collectAmountBigFloat := big.NewFloat(collectAmount)
	multiplier := big.NewFloat(math.Pow(10, float64(sv.wk.ENVConfig.AssetDecimal)))
	collectFeeAmountChainNumberFloat := collectAmountBigFloat.Mul(collectAmountBigFloat, multiplier)
	// Convert to big.Int (wei must be integer, truncate any decimal part)
	collectFeeAmountChainNumber, _ := collectFeeAmountChainNumberFloat.Int(nil)
	collectFeeAmountChainNumberString := collectFeeAmountChainNumber.String()
	//
	logData["collectAmount"] = collectAmount
	logData["currentAmountInDecimal"] = currentAmountInDecimal
	logData["totalSupllyAmount"] = totalSupllyAmount
	logData["thresholdInDecimal"] = thresholdInDecimal
	logData["collectFeeRate"] = collectFeeRate
	logData["collectFeeAmountChainNumberString"] = collectFeeAmountChainNumberString
	//
	fmt.Println("--------------------------------")
	fmt.Println("collectAmount: ", collectAmount)
	fmt.Println("currentAmountInDecimal: ", currentAmountInDecimal)
	fmt.Println("totalSupllyAmount: ", totalSupllyAmount)
	fmt.Println("thresholdInDecimal: ", thresholdInDecimal)
	fmt.Println("collectFeeRate: ", collectFeeRate)
	fmt.Println("collectAmountBigFloat: ", collectAmountBigFloat)
	fmt.Println("collectFeeAmountChainNumber: ", collectFeeAmountChainNumber)
	fmt.Println("collectFeeAmountChainNumberString: ", collectFeeAmountChainNumberString)
	//
	hexData := func(b []byte) string { return "0x" + hex.EncodeToString(b) }
	// Parse ABIs
	erc20Parsed, err := abi.JSON(strings.NewReader(strategyABI.ERC20ABI))
	if err != nil {
		return err
	}
	// Build withdraw call data: withdraw(amount, userAddress)
	amountBI := new(big.Int)
	if _, ok := amountBI.SetString(collectFeeAmountChainNumberString, 10); !ok {
		return fmt.Errorf("invalid amount: %s", collectFeeAmountChainNumberString)
	}
	withdrawData, err := erc20Parsed.Pack("transfer", common.HexToAddress(sv.wk.ExtendConfig.CollectFeeWallet), amountBI)
	if err != nil {
		return err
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
	fmt.Println("call collect fee thirdweb")
	log.Info("call collect fee to "+sv.wk.ExtendConfig.CollectFeeWallet, "CollectFee", logData)
	//add timeout to context
	ctxTimeout, cancel := context.WithTimeout(ctx, sv.wk.ENVConfig.ClientTimeout)
	defer cancel()
	resp, err := twebClient.SVC.UsePermission(ctxTimeout, permReq)
	if err != nil {
		log.Error("CollectFee: "+err.Error(), "CollectFee", logData)
		return err
	}
	_ = resp
	//
	fmt.Println("collect fee  success")
	return nil
}
