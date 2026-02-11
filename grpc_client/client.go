package grpc_client

import (
	"fmt"
	"os"

	thirdweb "github.com/KOPs-ai/proto/client/go/thridweb"
	"github.com/joho/godotenv"
)

func InitClientService() error {
	err := godotenv.Load(os.ExpandEnv("/config/.env"))
	if err != nil {
		err := godotenv.Load(os.ExpandEnv(".env"))
		if err != nil {
			panic(err)
		}
	}
	if os.Getenv("ENV") != "local" {
		thirdweb.NewThirdwebServiceClient("micros.mozai-wallet.thirdweb")
		if err != nil {
			return err
		}
	} else { //local
		err = thirdweb.NewThirdwebServiceClient("localhost:30001")
		if err != nil {
			return err
		}
	}

	fmt.Println("Thirdweb Client Service Initialized")
	return nil
}
