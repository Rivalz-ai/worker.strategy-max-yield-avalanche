package main

import (
	"context"
	"crypto/ecdsa"
	"encoding/hex"
	"fmt"
	"log"
	"math/big"
	"os"
	"strings"
	"time"

	"github.com/joho/godotenv"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/accounts/abi/bind"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"
)

const (
	CHAIN_ID = 43114 // Avalanche C-Chain

	// Euler Earn vault from your link
	EULER_EARN_VAULT = "0x4aF3aBE954259fb70b97C57EBD7Ac1eb822028Ef"

	// If vault.asset() == USDC, treat "5$" as 5 USDC
	USDC = "0xB97EF9Ef8734C71904D8002F8b6Bc66Dd9c48a6E"
)

var (
	erc4626ABI = mustABI(`[
		{"inputs":[],"name":"asset","outputs":[{"type":"address"}],"stateMutability":"view","type":"function"},
		{"inputs":[{"type":"uint256"},{"type":"address"}],"name":"deposit","outputs":[{"type":"uint256"}],"stateMutability":"nonpayable","type":"function"},
		{"inputs":[{"type":"uint256"},{"type":"address"},{"type":"address"}],"name":"redeem","outputs":[{"type":"uint256"}],"stateMutability":"nonpayable","type":"function"},
		{"inputs":[{"type":"address"}],"name":"balanceOf","outputs":[{"type":"uint256"}],"stateMutability":"view","type":"function"}
	]`)

	erc20ABI = mustABI(`[
		{"inputs":[{"type":"address"},{"type":"uint256"}],"name":"approve","outputs":[{"type":"bool"}],"stateMutability":"nonpayable","type":"function"},
		{"inputs":[],"name":"decimals","outputs":[{"type":"uint8"}],"stateMutability":"view","type":"function"}
	]`)
)

func main() {
	err := godotenv.Load(".env")
	if err != nil {
		log.Fatal("Error loading .env file")
	}

	rpc := os.Getenv("RPC")
	pk := os.Getenv("PRIVATE_KEY")
	if rpc == "" || pk == "" {
		log.Fatal("AVAX_RPC or PRIVATE_KEY missing")
	}

	client := mustClient(rpc)
	privateKey, wallet := mustKey(pk)
	fmt.Println("Wallet:", wallet.Hex())

	auth, err := bind.NewKeyedTransactorWithChainID(privateKey, big.NewInt(CHAIN_ID))
	if err != nil {
		log.Fatalf("transactor: %v", err)
	}
	ctx := context.Background()

	vaultAddr := common.HexToAddress(EULER_EARN_VAULT)
	//vault := bind.NewBoundContract(vaultAddr, erc4626ABI, client, client, client)

	asset := common.HexToAddress(USDC)
	amount := big.NewInt(5_000_000)

	// 4) Approve
	sendTx(ctx, client, auth, asset, erc20ABI, "approve", vaultAddr, amount)
	fmt.Println("Approved")

	// 5) Deposit
	sendTx(ctx, client, auth, vaultAddr, erc4626ABI, "deposit", amount, wallet)
	fmt.Println("Deposited")

	time.Sleep(3 * time.Minute)
	// 6) Redeem all shares
	shares := balanceOf(ctx, client, vaultAddr, wallet)
	fmt.Println("Shares:", shares.String())
	if shares.Sign() == 0 {
		log.Fatal("No shares minted; abort")
	}
	sendTx(ctx, client, auth, vaultAddr, erc4626ABI, "redeem", shares, wallet, wallet)
	fmt.Println("Redeemed all (withdraw all)")
}

func amountForFiveDollarsish(asset common.Address, decimals uint8) *big.Int {
	if strings.EqualFold(asset.Hex(), USDC) {
		return big.NewInt(5_000_000) // 5 USDC (6 decimals)
	}
	// fallback: 5 tokens
	pow := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(decimals)), nil)
	return new(big.Int).Mul(big.NewInt(5), pow)
}

func balanceOf(ctx context.Context, client *ethclient.Client, vault, owner common.Address) *big.Int {
	c := bind.NewBoundContract(vault, erc4626ABI, client, client, client)
	var out []interface{}
	if err := c.Call(&bind.CallOpts{Context: ctx}, &out, "balanceOf", owner); err != nil {
		log.Fatalf("balanceOf: %v", err)
	}
	return out[0].(*big.Int)
}

func callAddress(ctx context.Context, c *bind.BoundContract, method string, args ...interface{}) common.Address {
	var out []interface{}
	if err := c.Call(&bind.CallOpts{Context: ctx}, &out, method, args...); err != nil {
		log.Fatalf("%s: %v", method, err)
	}
	return out[0].(common.Address)
}

func callUint8(ctx context.Context, c *bind.BoundContract, method string, args ...interface{}) uint8 {
	var out []interface{}
	if err := c.Call(&bind.CallOpts{Context: ctx}, &out, method, args...); err != nil {
		log.Fatalf("%s: %v", method, err)
	}
	return out[0].(uint8)
}

func sendTx(ctx context.Context, client *ethclient.Client, auth *bind.TransactOpts, to common.Address, a abi.ABI, method string, args ...interface{}) {
	txAuth := *auth
	txAuth.Context = ctx

	contract := bind.NewBoundContract(to, a, client, client, client)
	tx, err := contract.Transact(&txAuth, method, args...)
	if err != nil {
		log.Fatalf("tx %s: %v", method, err)
	}
	receipt, err := bind.WaitMined(ctx, client, tx)
	if err != nil {
		log.Fatalf("wait %s: %v", method, err)
	}
	if receipt.Status != 1 {
		log.Fatalf("revert %s: %s", method, tx.Hash().Hex())
	}
	time.Sleep(400 * time.Millisecond)
}

func mustClient(rpc string) *ethclient.Client {
	c, err := ethclient.Dial(rpc)
	if err != nil {
		log.Fatal(err)
	}
	return c
}

func mustKey(pk string) (*ecdsa.PrivateKey, common.Address) {
	pk = strings.TrimPrefix(pk, "0x")
	b, err := hex.DecodeString(pk)
	if err != nil {
		log.Fatal(err)
	}
	key, err := crypto.ToECDSA(b)
	if err != nil {
		log.Fatal(err)
	}
	return key, crypto.PubkeyToAddress(key.PublicKey)
}

func mustABI(s string) abi.ABI {
	a, err := abi.JSON(strings.NewReader(s))
	if err != nil {
		panic(err)
	}
	return a
}
