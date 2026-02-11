package main

import (
	"context"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/handler"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/models"
	svc "github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/service"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/worker"

	//"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service"

	//"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/apm/apmelk"
	//"context"
	"fmt"
	"time"
)

/*
1. worker consume event strategry từ kafka lưu vào db
2. mỗi interval, cronjob quét các strategry từ db và process,
*/
func main() {
	fmt.Println("UTC TIME: ", time.Now().UTC())

	var wk worker.Worker
	//enable apm
	apm_cfg := &service.ApmConfig{
		Enable: true,
	}
	//enable mongodb

	mgo_cfg := &service.MongoConfig{
		Model: models.LoadModels(),
	}

	subCfg := &service.SubConfig{
		Enable:  true,
		SubType: "kafka",
	}
	handler := &handler.Handler{}
	//init worker & load extend config
	wk.Initial("worker-strategry/max-yield-hypurrfi-hyperlend", handler.ProcessEvent, apm_cfg, subCfg, mgo_cfg)
	wk.LoadExtendConfig()
	//
	handler.Init(&wk)

	mainService := &svc.MainService{}
	mainService.Init(&wk)
	mainService.UpdateAgentStatsByWorkerWithdraw(context.Background(), "0xac17f20e7b03deba1cc5c3407dc6379f947a836f", "65700000")
}
