package job

import (
	"context"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/handler"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/worker"
)

func (j *Job) InitJob(wk *worker.Worker, ctx context.Context) error {
	//get current env
	//env := os.Getenv("ENV")
	var err error
	err = j.initMovingJob(wk, ctx)
	if err != nil {
		log.Error(err.Error(), "InitMovingJob")
		return err
	}
	//
	return err
}

func (j *Job) initMovingJob(wk *worker.Worker, ctx context.Context) error {
	MovingHandler := &handler.MainHandler{}
	MovingHandler.Init(wk)
	err := j.add(MovingHandler.Run, 10, ctx)
	if err != nil {
		log.Error(err.Error(), "InitMovingJob")
		return err
	}
	return nil
}
