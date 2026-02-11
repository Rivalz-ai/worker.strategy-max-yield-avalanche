package repository

import (
	"context"
	"errors"
	"time"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/dto"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/event"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
)

func (sv *Repository) WriteEventLog(ctx context.Context, e event.Event, event_id string) error {
	//check event id exist or not
	filter := bson.M{
		"jobId": event_id,
	}
	eventLog := &dto.EventLog{}
	err := sv.colEventLog.FindOne(ctx, filter).Decode(eventLog)
	is_exist := true
	if err != nil {
		if err == mongo.ErrNoDocuments {
			is_exist = false
		} else {
			log.Error("Get Event Log: "+err.Error(), "WriteEventLog", event_id)
			return err
		}
	}
	//
	if is_exist {
		return errors.New("DUPLICATE")
	}
	eventDB := map[string]interface{}{
		"eventName": e.EventName,
		"eventData": e.EventData,
		"createdAt": time.Now().UTC(),
		"updatedAt": time.Now().UTC(),
		"jobId":     event_id,
		"status":    "processing",
	}
	_, err = sv.colEventLog.InsertOne(ctx, eventDB)
	if err != nil {
		log.Error("Write Event Log: "+err.Error(), "WriteEventLog", eventDB)
		return err
	}
	return nil
}
func (sv *Repository) UpdateEventStatusByID(ctx context.Context, id, status, reason string) error {
	_, err := sv.colEventLog.UpdateOne(ctx, bson.M{"jobId": id}, bson.M{"$set": bson.M{"status": status, "reason": reason}})
	if err != nil {
		log.Error("Update Event Status: "+err.Error(), "UpdateEventStatusByID", id)
		return err
	}
	return nil
}
