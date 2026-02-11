package web3

import (
	"encoding/hex"
	"fmt"
	"github.com/ethereum/go-ethereum/accounts/abi"
	"strings"
)

func UndoPadding(raw string) string {
	return "0x" + raw[len(raw)-40:]
}

func StandardizeAddress(address string) string {
	return strings.ToLower(UndoPadding(address))
}

func ParseFunctionData(contractABI, funcName, logData string) ([]interface{}, error) {
	// Create a new ABI parser
	parsedABI, err := abi.JSON(strings.NewReader(contractABI))
	if err != nil {
		return nil, err
	}
	dataBytes, err := hex.DecodeString(logData)
	if err != nil {
		return nil, err
	}

	values, err := parsedABI.Unpack(funcName, dataBytes)
	if err != nil {
		return nil, err
	}
	return values, nil
}

func GenWeb3CallSignature(contractAbi, funcName string, data []interface{}) (string, error) {
	parsed, err := abi.JSON(strings.NewReader(contractAbi))
	if err != nil {
		return "", err
	}
	sig, err := parsed.Pack(funcName, data...)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("0x%s", hex.EncodeToString(sig)), nil
}

func ParseMethodInputData(contractAbi, methodId, data string) ([]interface{}, error) {
	parsed, err := abi.JSON(strings.NewReader(contractAbi))
	if err != nil {
		return nil, err
	}

	methodByte, err := hex.DecodeString(methodId)
	if err != nil {
		return nil, err
	}
	method, err := parsed.MethodById(methodByte)
	if err != nil {
		return nil, err
	}
	input := method.Inputs
	param, err := hex.DecodeString(data)
	if err != nil {
		return nil, err
	}
	v, err := input.Unpack(param)
	if err != nil {
		return nil, err
	}
	return v, nil
}

func DecodeHexData(params []string, data string) ([]interface{}, error) {
	args := abi.Arguments{}
	for _, param := range params {
		t, err := abi.NewType(param, "", nil)
		if err != nil {
			return nil, err
		}
		args = append(args, abi.Argument{Type: t})
	}
	v, err := hex.DecodeString(data)
	if err != nil {
		return nil, err
	}
	o, err := args.Unpack(v)
	if err != nil {
		return nil, err
	}
	return o, nil
}
