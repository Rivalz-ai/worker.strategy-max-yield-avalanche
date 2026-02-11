package queue

import (
	"context"
	"fmt"
	"time"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db/mongo"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"go.mongodb.org/mongo-driver/bson"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db/mongo/status"
)

// DBUniqueQueueConnector ...
type DBUniqueQueueConnector struct {
	name            string
	channels        []*DBUniqueQueueChannel
	queueDB         *mongo.Collection
	acceptableTopic []string
	config          *UniqueQueueConfiguration
}

// pickFreeChannel finds and returns the index of the first available channel for processing.
// It starts searching from the specified start index and goes up to the limit.
// If no free channel is found, it returns -1.
func (dbc *DBUniqueQueueConnector) pickFreeChannel(start int, limit int) int {
	// Initialize quota to limit
	quota := limit
	// Start searching from the specified start index
	i := start
	// Loop until quota is greater than 0
	for quota > 0 {
		// Check if the channel at index i is not currently being processed
		if !dbc.channels[i].processing {
			// Mark the channel as processing
			dbc.channels[i].processing = true
			// Return the index of the available channel
			return i
		}
		// Move to the next channel index in a circular manner
		i = (i + 1) % limit
		// Decrement the quota
		quota--
	}
	// If no free channel is found, return -1
	return -1
}

var uniqueDefaultQuery = &UniqueQueueItem{
	ProcessBy: "NONE",
}

// start is a method of DBUniqueQueueConnector that continuously picks free channels and processes items from the queue.
func (dbc *DBUniqueQueueConnector) start() {
	var channelNum = len(dbc.channels)
	var counter = 0
	for !IsSigTerm {
		// pick channel
		picked := -1
		for picked < 0 {
			picked = dbc.pickFreeChannel(0, channelNum)
			if picked < 0 {
				// if all channels are busy, wait before trying again
				time.Sleep(10 * time.Millisecond)
			}
		}

		// process item from queue
		resp := dbc.queueDB.Update(context.Background(), uniqueDefaultQuery, &UniqueQueueItem{
			ProcessBy:       dbc.name + " - " + dbc.channels[picked].name,
			ConsumerVersion: dbc.config.Version,
		})

		if resp.Status == status.DBStatus.Ok {
			item := resp.Data.([]*UniqueQueueItem)[0]
			dbc.channels[picked].putItem(item)
			continue
		} else {
			// if no item found, mark channel as not processing and wait before trying again
			dbc.channels[picked].processing = false
			time.Sleep(time.Duration(dbc.config.SelectorDelayEmptyQueueMS) * time.Millisecond)
		}

		// check & clean old item
		counter++
		if counter > 500 {
			oldTime := time.Now().Add(-(time.Duration(dbc.config.OldVersionTimeoutS) * time.Second))
			// clean old items with a different version
			res := dbc.queueDB.UpdateMany(context.Background(), &bson.M{
				"process_by": bson.M{
					"$ne": "NONE",
				},
				"consumer_version": bson.M{
					"$ne": dbc.config.Version,
				},
				"updated_time": bson.M{
					"$lt": oldTime,
				},
			}, &bson.M{
				"process_by":       "NONE",
				"consumer_version": "NONE",
			})
			if res.Total > 0 {
				log.Info(fmt.Sprintf("Clean %d old version items", res.Total))
			}

			// clean old items for all versions
			oldTime = oldTime.Add(-(time.Duration(dbc.config.CurVersionTimeoutS) * time.Second))
			dbc.queueDB.UpdateMany(context.Background(), &bson.M{
				"process_by": bson.M{
					"$ne": "NONE",
				},
				"last_updated_time": bson.M{
					"$lt": oldTime,
				},
			}, &bson.M{
				"process_by":       "NONE",
				"consumer_version": "NONE",
			})

			counter = 0
		}

	}
}
