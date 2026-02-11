package main

import (
	be "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/error"
	e "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/event"
	worker "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service/worker/publisher"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"

	//"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/encrypt"
	//"encoding/json"
	//"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service"
	"fmt"
	"time"

	//"sync"
	"os"
	"os/signal"
	"syscall"
)

type Worker struct {
	worker.Worker
}

func main() {
	//
	var w Worker

	/*publisher_cfg:=&service.PubConfig{
		PubType:"kafka",
	}*/
	w.Initial("test") //paste function process worker here
	w.WorkerProcess()
}

type out struct {
	P1 string `json:"p1"`
	P2 string `json:"p2"`
}

func (wk *Worker) WorkerProcess() error {
	//TODO:
	//do some logic here
	fmt.Println("worker process start", time.Now())
	errorCh := make(chan *be.Error)
	successCh := make(chan string)
	total := 0
	//
	go func() {
		for i := 0; i < 1000; i++ {

			ev := e.Event{
				EventName: "test",
				EventData: map[string]interface{}{
					"order": utils.IntToS(i),
					"key":   utils.IntToS(i % 3),
					"date":  time.Now(),
				},
			}
			//array_byte, _ := json.Marshal(ev)
			//fmt.Println("hash: ",encrypt.HashMD5(string(array_byte)))
			wk.PushEventAsync(ev, errorCh, successCh)
			//fmt.Println(i)

		}
		fmt.Println("done push", time.Now())
	}()
	//
	go func() {
		for err := range errorCh {
			fmt.Printf("err: %+v\r\n", err)
			//err.Key() => HASH of event can not push to Topic
			//err.Msg() => message error
		}
	}()
	go func() {
		for hash_string := range successCh {
			if hash_string != "" {
				total += 1
			}
			//hash_string is HASH of event was push to topic successfully
			//fmt.Printf("success: %+v\r\n",hash)
			//_ = hash
		}
	}()
	//
	var gracefulStop = make(chan os.Signal)
	signal.Notify(gracefulStop, syscall.SIGTERM)
	signal.Notify(gracefulStop, syscall.SIGINT)
	<-gracefulStop
	fmt.Println("success: ", total)
	//
	fmt.Println("worker process done", time.Now())
	return nil
}
