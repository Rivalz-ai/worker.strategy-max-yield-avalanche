package protocol

import (
	"os"

	"github.com/KOPs-ai/proto/client/go/hyperlend"
	"github.com/KOPs-ai/proto/client/go/hypurrfi"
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
		err = hypurrfi.NewHypurrfiServiceClient("micros.protocol.hypurrfi")
		if err != nil {
			return err
		}
	} else { //local
		err = hypurrfi.NewHypurrfiServiceClient("localhost:30001")
		if err != nil {
			return err
		}
	}
	if os.Getenv("ENV") != "local" {
		err = hyperlend.NewHyperlendServiceClient("micros.protocol.hyperlend")
		if err != nil {
			return err
		}
	} else { //local
		err = hyperlend.NewHyperlendServiceClient("localhost:30002")
		if err != nil {
			return err
		}
	}
	return nil
}
