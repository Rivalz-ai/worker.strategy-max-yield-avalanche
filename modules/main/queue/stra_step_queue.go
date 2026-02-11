package queue

import (
	"context"
	"strings"
	"time"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/dto"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type StrategyStepQueueItem struct {
	ID                  primitive.ObjectID     `json:"id,omitempty" bson:"_id,omitempty"`
	StrategyID          string                 `json:"strategyId,omitempty" bson:"strategyId,omitempty"`
	WalletAddress       string                 `json:"walletAddress,omitempty" bson:"walletAddress,omitempty"`
	OrchestratorAddress string                 `json:"orchestratorAddress,omitempty" bson:"orchestratorAddress,omitempty"`
	Step                int                    `json:"step,omitempty" bson:"step,omitempty"`
	Counter             int64                  `json:"counter,omitempty" bson:"counter,omitempty"`
	Data                map[string]interface{} `json:"data,omitempty" bson:"data,omitempty"`
	TransactionID       string                 `json:"transactionId,omitempty" bson:"transactionId,omitempty"`
	CreatedAt           time.Time              `json:"createdAt,omitempty" bson:"createdAt,omitempty"`
	UpdatedAt           time.Time              `json:"updatedAt,omitempty" bson:"updatedAt,omitempty"`
	Active              bool                   `json:"active,omitempty" bson:"active,omitempty"`
	ReferenceId         string                 `json:"referenceId,omitempty" bson:"referenceId,omitempty"`
	Action              *dto.StrategyAction    `json:"action,omitempty" bson:"action,omitempty"`
	CronJobDoubleCheck  bool                   `json:"cronJobDoubleCheck,omitempty" bson:"cronJobDoubleCheck,omitempty"`
	Name                string                 `json:"name,omitempty" bson:"name,omitempty"`
}
type QueueStepItemAddRequest struct {
	StrategyUser  *dto.StrategyUser
	Step          int
	TransactionID string
	Data          map[string]interface{}
	Name          string
}

// add item to queue, return _id from database if inserted
func (sv *QueueService) AddStepQueueItem(ctx context.Context, request *QueueStepItemAddRequest) (primitive.ObjectID, error) {
	//upsert với key strategyId, walletAddress, orchestratorAddress, step
	filter := bson.M{
		"strategyId":          request.StrategyUser.StrategyID,
		"walletAddress":       strings.ToLower(request.StrategyUser.WalletAddress),
		"orchestratorAddress": strings.ToLower(request.StrategyUser.OrchestratorAddress),
		"transactionId":       request.TransactionID,
		"step":                request.Step,
	}
	now := time.Now().UTC()
	upsert := bson.M{
		"$set": bson.M{
			"strategyId":          request.StrategyUser.StrategyID,
			"walletAddress":       strings.ToLower(request.StrategyUser.WalletAddress),
			"orchestratorAddress": strings.ToLower(request.StrategyUser.OrchestratorAddress),
			"step":                request.Step,
			"transactionId":       request.TransactionID,
			"name":                request.Name,
			"updatedAt":           now,
			"active":              true,
			"data":                request.Data,
			"counter":             1,
		},
		"$setOnInsert": bson.M{
			"createdAt": now,
		},
	}
	// Use FindOneAndUpdate with ReturnDocument After to get the document after upsert
	result := sv.colQueueStep.FindOneAndUpdate(ctx, filter, upsert,
		options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After))

	var resultDoc StrategyStepQueueItem
	err := result.Decode(&resultDoc)
	if err != nil {
		return primitive.NilObjectID, err
	}
	return resultDoc.ID, nil
}

// read last step item from queue
func (sv *QueueService) ReadFirstStepItemFromQueue(ctx context.Context, strategyUser *dto.StrategyUser, transactionID string) (*StrategyStepQueueItem, error) {
	filter := bson.M{
		"strategyId":          strategyUser.StrategyID,
		"walletAddress":       strings.ToLower(strategyUser.WalletAddress),
		"orchestratorAddress": strings.ToLower(strategyUser.OrchestratorAddress),
		"transactionId":       transactionID,
		"active":              true,
	}
	now := time.Now().UTC()
	//cập nhật updateAt để biết item trong queue có được quyệt qua
	update := bson.M{"$set": bson.M{"updatedAt": now}}
	result := sv.colQueueStep.FindOneAndUpdate(ctx, filter, update, options.FindOneAndUpdate().SetSort(bson.M{"createdAt": 1}))
	item := &StrategyStepQueueItem{}
	if result.Err() != nil {
		if result.Err() == mongo.ErrNoDocuments {
			return nil, nil
		}
		return nil, result.Err()
	}
	err := result.Decode(item)
	if err != nil {
		return nil, err
	}
	return item, nil
}

// delete step item from queue by tx
func (sv *QueueService) DeleteStepItemFromQueueByID(ctx context.Context, ID primitive.ObjectID) error {
	_, err := sv.colQueueStep.UpdateOne(ctx, bson.M{"_id": ID}, bson.M{"$set": bson.M{"active": false, "updatedAt": time.Now().UTC()}})
	if err != nil {
		return err
	}
	return nil
}

// delete all step item from queue by tx, update many
func (sv *QueueService) DeleteAllStepItemFromQueueByUser(ctx context.Context, strategyId, walletAddress, orchestratorAddress string) error {
	filter := bson.M{
		"strategyId":          strategyId,
		"walletAddress":       strings.ToLower(walletAddress),
		"orchestratorAddress": strings.ToLower(orchestratorAddress),
	}
	_, err := sv.colQueueStep.UpdateMany(ctx, filter, bson.M{"$set": bson.M{"active": false, "updatedAt": time.Now().UTC()}})
	if err != nil {
		return err
	}
	return nil
}

func (sv *QueueService) UpdateStepItemDataFromQueueByID(ctx context.Context, ID primitive.ObjectID, data map[string]interface{}) error {
	_, err := sv.colQueueStep.UpdateOne(ctx, bson.M{"_id": ID}, bson.M{"$set": bson.M{"data": data, "updatedAt": time.Now().UTC()}})
	if err != nil {
		return err
	}
	return nil
}
func (sv *QueueService) UpdateStepItemLogIDFromQueueByID(ctx context.Context, ID primitive.ObjectID, log string, action *dto.StrategyAction) error {
	//update document có id và (field CronJobDoubleCheck ko tồn tại hoặc tồn tại nhưng có value là false hoặc nil), nếu CronJobDoubleCheck true ko update, vì cronjob đã update success, việc tiếp tục update sẽ ghi đè làm sai
	filter := bson.M{
		"_id": ID,
		"$or": []bson.M{
			{"cronJobDoubleCheck": bson.M{"$exists": false}},
			{"cronJobDoubleCheck": false},
			{"cronJobDoubleCheck": nil},
		},
	}
	_, err := sv.colQueueStep.UpdateOne(ctx, filter, bson.M{"$set": bson.M{"log": log, "action": action, "updatedAt": time.Now().UTC()}})
	if err != nil {
		return err
	}
	return nil
}
func (sv *QueueService) UpdateIndexFromStepQueueItem(ctx context.Context, ID primitive.ObjectID, index int) error {
	filter := bson.M{
		"_id": ID,
	}

	// Update fields and increment counter
	// $set and $inc must be siblings, not nested
	update := bson.M{
		"$set": bson.M{
			"step":         index,
			"updatedAt":    time.Now().UTC(),
			"isGoBackStep": index,
		},
		"$inc": bson.M{
			"counter": 1, // Increment counter by 1 each time this function is called
		},
	}

	_, err := sv.colQueueStep.UpdateOne(ctx, filter, update)
	if err != nil {
		return err
	}
	return nil
}
