package aave

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"strings"

	strategyABI "github.com/Rivalz-ai/worker-strategy.max-yield-v2/define/abi"
	protocol "github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/service/protocol"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/ethclient"
)

func (p *Aave) GetSuppliedBalance(ctx context.Context, input protocol.ProtocolIn) (string, error) {
	if input.UserStrategy == nil {
		return "", errors.New("userStrategy is nil")
	}
	if input.StrategyData == nil {
		return "", errors.New("strategyData is nil")
	}
	logData := utils.Dictionary()
	logData["poolAddress"] = p.PoolAddress
	logData["account"] = input.UserStrategy.OrchestratorAddress
	client, err := ethclient.Dial(p.Wk.ExtendConfig.NodeURL)
	if err != nil {
		log.Error("New Client: "+err.Error(), "GetSuppliedBalance", logData)
		return "", err
	}
	poolAddress := common.HexToAddress(strings.ToLower(p.PoolAddress))
	parsedABI, err := abi.JSON(strings.NewReader(ABI))
	if err != nil {
		log.Error("Parse ABI: "+err.Error(), "GetSuppliedBalance", logData)
		return "", err
	}
	//
	getATokenData, err := parsedABI.Pack("getReserveAToken", common.HexToAddress(p.Wk.ENVConfig.TOKEN_ADDRESS))
	if err != nil {
		log.Error("Pack Get Reserve A Token: "+err.Error(), "GetSuppliedBalance", logData)
		return "", err
	}
	rawAToken, err := client.CallContract(ctx, ethereum.CallMsg{
		To:   &poolAddress,
		Data: getATokenData,
	}, nil)
	if err != nil {
		log.Error("Call Contract getReserveAToken aave: "+err.Error(), "GetSuppliedBalance", logData)
		return "", err
	}
	var aToken common.Address
	err = parsedABI.UnpackIntoInterface(&aToken, "getReserveAToken", rawAToken)
	if err != nil {
		log.Error("Unpack Into Interface: "+err.Error(), "GetSuppliedBalance", logData)
		return "", err
	}

	// Check if aToken address is valid (not zero address)
	if aToken == (common.Address{}) {
		log.Error("aToken address is zero address", "GetSuppliedBalance", logData)
		return "0", nil
	}

	//
	erc20Parsed, err := abi.JSON(strings.NewReader(strategyABI.ERC20ABI))
	if err != nil {
		log.Error("Parse ABI: "+err.Error(), "GetSuppliedBalance", logData)
		return "", err
	}

	// Convert orchestrator address to common.Address
	orchestratorAddr := common.HexToAddress(strings.ToLower(input.UserStrategy.OrchestratorAddress))
	logData["aToken"] = aToken.Hex()
	fmt.Println("aToken", aToken.Hex())

	balanceData, err := erc20Parsed.Pack("balanceOf", orchestratorAddr)
	if err != nil {
		log.Error("Pack Balance Of: "+err.Error(), "GetSuppliedBalance", logData)
		return "", err
	}
	result, err := client.CallContract(ctx, ethereum.CallMsg{
		To:   &aToken,
		Data: balanceData,
	}, nil)
	if err != nil {
		log.Error("Call Contract balanceOf aave: "+err.Error(), "GetSuppliedBalance", logData)
		return "", err
	}
	var balance *big.Int
	err = erc20Parsed.UnpackIntoInterface(&balance, "balanceOf", result)
	if err != nil {
		log.Error("Unpack Into Interface: "+err.Error(), "GetSuppliedBalance", logData)
		return "", err
	}
	return balance.String(), nil
}
