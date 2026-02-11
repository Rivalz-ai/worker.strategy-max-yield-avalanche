package main

import (
	"fmt"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/event"
	worker "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service/worker/event"
)

type Worker struct {
	worker.Worker
}

func main() {
	//
	var w Worker
	w.Initial("worker-demo", w.WorkerProcess) //paste function process worker here
	w.Start()
}

func (wk *Worker) WorkerProcess(event event.Event) error {
	//TODO:
	//do some logic here
	fmt.Printf("%+v\r\n", event)
	return nil
}
