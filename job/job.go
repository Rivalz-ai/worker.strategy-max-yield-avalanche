package job

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/go-co-op/gocron/v2"
)

type JobHandler func(context.Context)
type Job struct {
	Job gocron.Scheduler
}

func NewJob() (*Job, error) {
	job, err := gocron.NewScheduler(gocron.WithLocation(time.UTC))
	if err != nil {
		return nil, err
	}
	return &Job{
		Job: job,
	}, nil
}
func (j *Job) add(jh JobHandler, interval int, ctx context.Context) error {
	task, err := j.Job.NewJob(
		gocron.DurationJob(
			time.Duration(interval)*time.Second,
		),
		gocron.NewTask(
			jh,
			ctx,
		),
		gocron.WithSingletonMode(gocron.LimitModeReschedule),
	)
	if err != nil {
		return err
	}
	log.Info(fmt.Sprintf("Job added: %v", task.ID()))
	return nil
}

// add job run at time
func (j *Job) addAt(jh JobHandler, h, m int, ctx context.Context) error {
	task, err := j.Job.NewJob(
		gocron.DailyJob(
			1,
			gocron.NewAtTimes(gocron.NewAtTime(uint(h), uint(m), 0)), // 00:15:00
		),
		gocron.NewTask(
			jh,
			ctx,
		),
	)
	if err != nil {
		return err
	}
	log.Info(fmt.Sprintf("JobAt added: %v", task.ID()))
	return nil
}
func (j *Job) Start() error {
	//
	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)
	//
	j.Job.Start()
	// block until receive terminal signal
	select {
	case <-c:
		log.Warn("Jobs Shutting down")
	}
	err := j.Job.Shutdown()
	return err
}
