package euler

import (
	"context"
	"errors"
	"math/big"
	"strings"

	protocol "github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/service/protocol"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/ethclient"
)

func (p *Euler) GetSuppliedBalance(ctx context.Context, input protocol.ProtocolIn) (string, error) {
	if input.UserStrategy == nil {
		return "", errors.New("userStrategy is nil")
	}
	if input.StrategyData == nil {
		return "", errors.New("strategyData is nil")
	}
	poolAddress := common.HexToAddress(strings.ToLower(p.PoolAddress))
	logData := utils.Dictionary()
	logData["poolAddress"] = p.PoolAddress
	logData["account"] = input.UserStrategy.OrchestratorAddress
	parsedABI, err := abi.JSON(strings.NewReader(ABI))
	if err != nil {
		log.Error("Parse ABI: "+err.Error(), "GetSuppliedBalanceEuler", logData)
		return "", err
	}
	client, err := ethclient.Dial(p.Wk.ExtendConfig.NodeURL)
	if err != nil {
		log.Error("New Client: "+err.Error(), "GetSuppliedBalanceEuler", logData)
		return "", err
	}
	// -------- 1. Get shares --------
	balanceData, _ := parsedABI.Pack("balanceOf", common.HexToAddress(input.UserStrategy.OrchestratorAddress))
	result, err := client.CallContract(ctx, ethereum.CallMsg{
		To:   &poolAddress,
		Data: balanceData,
	}, nil)
	if err != nil {
		log.Error("Call Contract: "+err.Error(), "GetSuppliedBalanceEuler", logData)
		return "", err
	}

	var shares *big.Int
	err = parsedABI.UnpackIntoInterface(&shares, "balanceOf", result)
	if err != nil {
		log.Error("Unpack Into Interface: "+err.Error(), "GetSuppliedBalanceEuler", logData)
		return "", err
	}

	// If user has 0 shares → supply balance is 0
	if shares.Cmp(big.NewInt(0)) == 0 {
		return "0", nil
	}

	// -------- 2. Convert shares → assets --------
	convertData, _ := parsedABI.Pack("convertToAssets", shares)
	result2, err := client.CallContract(ctx, ethereum.CallMsg{
		To:   &poolAddress,
		Data: convertData,
	}, nil)
	if err != nil {
		log.Error("Call Contract: "+err.Error(), "GetSuppliedBalanceEuler", logData)
		return "", err
	}

	var assets *big.Int
	err = parsedABI.UnpackIntoInterface(&assets, "convertToAssets", result2)
	if err != nil {
		log.Error("Unpack Into Interface: "+err.Error(), "GetSuppliedBalanceEuler", logData)
		return "", err
	}

	return assets.String(), nil
}
func (p *Euler) GetShareBalance(ctx context.Context, input protocol.ProtocolIn) (*big.Int, error) {
	if input.UserStrategy == nil {
		return nil, errors.New("userStrategy is nil")
	}
	if input.StrategyData == nil {
		return nil, errors.New("strategyData is nil")
	}
	poolAddress := common.HexToAddress(strings.ToLower(p.PoolAddress))
	logData := utils.Dictionary()
	logData["poolAddress"] = p.PoolAddress
	logData["account"] = input.UserStrategy.OrchestratorAddress
	parsedABI, err := abi.JSON(strings.NewReader(ABI))
	if err != nil {
		log.Error("Parse ABI: "+err.Error(), "GetShareBalanceEuler", logData)
		return nil, err
	}
	client, err := ethclient.Dial(p.Wk.ExtendConfig.NodeURL)
	if err != nil {
		log.Error("New Client: "+err.Error(), "GetShareBalanceEuler", logData)
		return nil, err
	}
	balanceData, _ := parsedABI.Pack("balanceOf", common.HexToAddress(input.UserStrategy.OrchestratorAddress))
	result, err := client.CallContract(ctx, ethereum.CallMsg{
		To:   &poolAddress,
		Data: balanceData,
	}, nil)
	if err != nil {
		log.Error("Call Contract: "+err.Error(), "GetShareBalanceEuler", logData)
		return nil, err
	}
	var shares *big.Int
	err = parsedABI.UnpackIntoInterface(&shares, "balanceOf", result)
	if err != nil {
		log.Error("Unpack Into Interface: "+err.Error(), "GetShareBalanceEuler", logData)
		return nil, err
	}
	return shares, nil
}
