package queue

import (
	"context"
	"sync"
	"time"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db/mongo"
)

// DBUniqueQueueChannel ...
type DBUniqueQueueChannel struct {
	name       string
	item       chan *UniqueQueueItem
	isActive   bool
	processing bool
	consumer   UniqueConsumeFn
	queueDB    *mongo.Collection
	consumedDB *mongo.Collection
	lock       *sync.Mutex
	config     *UniqueQueueConfiguration
}

// Error custom error of sdk
type Error struct {
	Type    string
	Message string
	Data    interface{}
}

// Error returns the error message
func (e *Error) Error() string {
	return e.Type + " : " + e.Message
}

// start is a method of DBUniqueQueueChannel that continuously processes items from the channel.
func (c *DBUniqueQueueChannel) start() {
	for {
		// Wait to receive an item from the channel
		item := <-c.item

		// If the item failed previously and needs to wait before retrying
		if item.LastFail != nil && time.Since(*item.LastFail).Seconds() < float64(c.config.WaitToRetryMS) {
			// Sleep for a duration based on the size of the item log
			time.Sleep(time.Duration(len(*item.Log)) * time.Second)
		}

		start := time.Now()
		consumer := c.consumer
		err := (error)(&Error{
			Type:    "INIT_MISSING",
			Message: "Consumer for " + item.Topic + " is not ready.",
		})

		// Execute the consumer function if available
		if consumer != nil {
			err = consumer(item)
		}

		// If no error from the consumer function
		if err == nil {
			c.queueDB.Delete(context.Background(), &UniqueQueueItem{
				ID: item.ID,
			})
			t := time.Since(start).Nanoseconds() / 1000000
			item.ProcessTimeMS = int(t)
			item.ID = nil
			c.consumedDB.Create(context.Background(), item)
		} else {
			now := time.Now()
			errStr := c.name + " " + time.Now().String() + " " + err.Error()
			l := 0
			if item.Log == nil {
				item.Log = &[]string{errStr}
			} else {
				l = len(*item.Log)
				if l > c.config.LogSize {
					// Crop the log if it exceeds the size limit
					tmp := (*item.Log)[l-4:]
					item.Log = &tmp
				}
				logs := append(*item.Log, errStr)
				item.Log = &logs
			}
			updater := &UniqueQueueItem{
				Log:      item.Log,
				LastFail: &now,
			}
			if l <= c.config.LogSize {
				// Update the item status
				updater.ProcessBy = "NONE"
			}
			c.queueDB.Update(context.Background(), &UniqueQueueItem{
				ID: item.ID,
			}, updater)
		}
		c.processing = false
	}
}

// putItem adds the given UniqueQueueItem to the channel.
// It returns true if the item was successfully added.
func (c *DBUniqueQueueChannel) putItem(item *UniqueQueueItem) bool {
	c.item <- item
	return true
}
