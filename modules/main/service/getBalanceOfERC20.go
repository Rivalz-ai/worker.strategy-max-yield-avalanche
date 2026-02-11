package service

import (
	"context"
	"fmt"
	"math/big"
	"strings"

	strategyABI "github.com/Rivalz-ai/worker-strategy.max-yield-v2/define/abi"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/accounts/abi/bind/v2"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/ethclient"
)

func (sv *MainService) GetBalanceOfERC20(ctx context.Context, walletAddress string, tokenAddress string) (string, error) {
	var client *ethclient.Client
	client, err := ethclient.Dial(sv.wk.ExtendConfig.NodeURL)
	if err != nil {
		log.Error(err.Error(), "GetBalanceOfERC20")
		return "", err
	}
	balance, err := getERC20Balance(walletAddress, common.HexToAddress(tokenAddress), client)
	if err != nil {
		return "", err
	}
	return balance.String(), nil
}

func getERC20Balance(walletAddr string, tokenAddr common.Address, client *ethclient.Client) (*big.Int, error) {
	parsedABI, err := abi.JSON(strings.NewReader(strategyABI.ERC20ABI))
	if err != nil {
		return nil, err
	}

	contract := bind.NewBoundContract(tokenAddr, parsedABI, client, client, client)

	var out []interface{}
	err = contract.Call(nil, &out, "balanceOf", common.HexToAddress(walletAddr))
	if err != nil {
		return nil, err
	}

	if len(out) != 1 {
		return nil, fmt.Errorf("unexpected balanceOf return value")
	}

	balance := *abi.ConvertType(out[0], new(*big.Int)).(**big.Int)
	return balance, nil // USDC: 6 decimals
}
