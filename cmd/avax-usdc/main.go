package main

import (
	"context"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/cmd/avax-usdc/config"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/grpc_client"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/handler"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/job"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/models"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/worker"

	//"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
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
	run()
}
func run() {
	fmt.Println("UTC TIME: ", time.Now().UTC())
	ctx := context.Background()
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
	wk.Initial("worker-strategry/mozai-maxyield-avax-usdc", handler.ProcessEvent, apm_cfg, subCfg, mgo_cfg)
	cfg := config.GetConfig()
	fmt.Printf("ENV config: %v\n", cfg)
	wk.LoadENVConfig(cfg)
	//
	handler.Init(&wk)
	//init grpc clients
	grpc_client.InitClientService()
	//
	//init cron job => snapshot APY from protocol
	job, err := job.NewJob()
	if err != nil {
		log.Error(err.Error(), "InitJob")
		return
	}
	err = job.InitJob(&wk, ctx)
	if err != nil {
		log.Error(err.Error(), "InitJob")
		return
	}
	go func() {
		job.Start()
		log.Info("Job started")
	}()

	//
	log.Info("Worker started")
	wk.Start()
}
