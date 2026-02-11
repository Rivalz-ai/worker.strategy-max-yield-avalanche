package main

import (
	"context"
	"crypto/ecdsa"
	"encoding/hex"
	"log"
	"math/big"
	"os"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/accounts/abi/bind"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/joho/godotenv"
)

const (
	CHAIN_ID = 43114

	SILO_CONFIG = "0x33fAdB3dB0A1687Cdd4a55AB0afa94c8102856A1"
	USDC        = "0xB97EF9Ef8734C71904D8002F8b6Bc66Dd9c48a6E"

	USDC_AMOUNT = 5_000_000 // $5 USDC (6 decimals)
)

/* ---------------- ABIs ---------------- */

var siloConfigABI = mustABI(`[{
	"inputs": [],
	"name": "getSilos",
	"outputs": [
		{"type": "address", "name": "silo0"},
		{"type": "address", "name": "silo1"}
	],
	"stateMutability": "view",
	"type": "function"
}]`)

var erc4626ABI = mustABI(`[
	{"name":"asset","outputs":[{"type":"address"}],"inputs":[],"stateMutability":"view","type":"function"},
	{"name":"deposit","inputs":[{"type":"uint256"},{"type":"address"}],"outputs":[{"type":"uint256"}],"stateMutability":"nonpayable","type":"function"},
	{"name":"redeem","inputs":[{"type":"uint256"},{"type":"address"},{"type":"address"}],"outputs":[{"type":"uint256"}],"stateMutability":"nonpayable","type":"function"},
	{"name":"balanceOf","inputs":[{"type":"address"}],"outputs":[{"type":"uint256"}],"stateMutability":"view","type":"function"}
]`)

var erc20ABI = mustABI(`[
	{"name":"approve","inputs":[{"type":"address"},{"type":"uint256"}],"outputs":[{"type":"bool"}],"stateMutability":"nonpayable","type":"function"}
]`)

/* ---------------- MAIN ---------------- */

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

	auth, _ := bind.NewKeyedTransactorWithChainID(privateKey, big.NewInt(CHAIN_ID))
	auth.Context = context.Background()

	// 1️⃣ Get silos
	// silo0, silo1 := getSilos(client)

	// 2️⃣ FORCE: find USDC silo only
	usdcSilo := common.HexToAddress("0x606fe9a70338e798a292ca22c1f28c829f24048e")

	// 3️⃣ Approve USDC
	sendTx(client, auth, common.HexToAddress(USDC), erc20ABI,
		"approve", usdcSilo, big.NewInt(USDC_AMOUNT))

	// 4️⃣ Deposit $5 USDC
	sendTx(client, auth, usdcSilo, erc4626ABI,
		"deposit", big.NewInt(USDC_AMOUNT), wallet)

	time.Sleep(3 * time.Minute)
	// 5️⃣ Redeem ALL shares
	shares := balanceOf(client, usdcSilo, wallet)
	if shares.Sign() == 0 {
		log.Fatal("no shares minted")
	}

	sendTx(client, auth, usdcSilo, erc4626ABI,
		"redeem", shares, wallet, wallet)

	log.Println("✅ USDC deposit + withdraw completed")
}

/* ---------------- HELPERS ---------------- */

func getSilos(client *ethclient.Client) (common.Address, common.Address) {
	cfg := bind.NewBoundContract(
		common.HexToAddress(SILO_CONFIG),
		siloConfigABI, client, client, client,
	)

	var out []interface{}
	cfg.Call(nil, &out, "getSilos")
	return out[0].(common.Address), out[1].(common.Address)
}

func findUSDCSilo(client *ethclient.Client, a, b common.Address) common.Address {
	usdc := common.HexToAddress(USDC)
	for _, silo := range []common.Address{a, b} {
		asset := callAsset(client, silo)
		if asset == usdc {
			return silo
		}
	}
	log.Fatal("USDC silo not found — abort")
	return common.Address{}
}

func callAsset(client *ethclient.Client, silo common.Address) common.Address {
	c := bind.NewBoundContract(silo, erc4626ABI, client, client, client)
	var out []interface{}
	c.Call(nil, &out, "asset")
	return out[0].(common.Address)
}

func balanceOf(client *ethclient.Client, silo, owner common.Address) *big.Int {
	c := bind.NewBoundContract(silo, erc4626ABI, client, client, client)
	var out []interface{}
	c.Call(nil, &out, "balanceOf", owner)
	return out[0].(*big.Int)
}

func sendTx(client *ethclient.Client, auth *bind.TransactOpts, to common.Address, abi abi.ABI, method string, args ...interface{}) {
	c := bind.NewBoundContract(to, abi, client, client, client)
	tx, err := c.Transact(auth, method, args...)
	if err != nil {
		log.Fatal(err)
	}
	bind.WaitMined(context.Background(), client, tx)
	time.Sleep(500 * time.Millisecond)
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
	b, _ := hex.DecodeString(pk)
	key, _ := crypto.ToECDSA(b)
	return key, crypto.PubkeyToAddress(key.PublicKey)
}

func mustABI(s string) abi.ABI {
	a, _ := abi.JSON(strings.NewReader(s))
	return a
}
