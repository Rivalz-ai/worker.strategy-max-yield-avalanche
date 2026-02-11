package queue

import (
	"context"
	"strings"
	"time"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/dto"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/worker"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type StrategyQueueItem struct {
	ID                  primitive.ObjectID     `json:"id,omitempty" bson:"_id,omitempty"`
	Type                string                 `json:"itemType,omitempty" bson:"itemType,omitempty"`
	StrategyID          string                 `json:"strategyId,omitempty" bson:"strategyId,omitempty"`
	WalletAddress       string                 `json:"walletAddress,omitempty" bson:"walletAddress,omitempty"`
	OrchestratorAddress string                 `json:"orchestratorAddress,omitempty" bson:"orchestratorAddress,omitempty"`
	Data                map[string]interface{} `json:"data,omitempty" bson:"data,omitempty"`
	TransactionID       string                 `json:"transactionId,omitempty" bson:"transactionId,omitempty"`
	CreatedAt           time.Time              `json:"createdAt,omitempty" bson:"createdAt,omitempty"`
	UpdatedAt           time.Time              `json:"updatedAt,omitempty" bson:"updatedAt,omitempty"`
	Active              bool                   `json:"active,omitempty" bson:"active,omitempty"`
}
type QueueItemAddRequest struct {
	StrategyUser *dto.StrategyUser
	IType        string
	Tx           string
	Data         map[string]interface{}
}
type QueueService struct {
	wk           *worker.Worker
	colQueue     *mongo.Collection
	colQueueStep *mongo.Collection
}

func (sv *QueueService) Init(wk *worker.Worker) {
	sv.wk = wk
	sv.colQueue = sv.wk.Mgo.Cols["strategy_queues"].GetCollection()
	sv.colQueueStep = sv.wk.Mgo.Cols["strategy_queue_steps"].GetCollection()
}

// add item to queue
func (sv *QueueService) AddItemToQueue(ctx context.Context, request *QueueItemAddRequest) error {
	//upsert với key strategyId, walletAddress, orchestratorAddress, itemType
	filter := bson.M{
		"strategyId":          request.StrategyUser.StrategyID,
		"walletAddress":       strings.ToLower(request.StrategyUser.WalletAddress),
		"orchestratorAddress": strings.ToLower(request.StrategyUser.OrchestratorAddress),
		"itemType":            request.IType,
	}
	now := time.Now().UTC()
	upsert := bson.M{
		"$set": bson.M{
			"strategyId":          request.StrategyUser.StrategyID,
			"walletAddress":       strings.ToLower(request.StrategyUser.WalletAddress),
			"orchestratorAddress": strings.ToLower(request.StrategyUser.OrchestratorAddress),
			"itemType":            request.IType,
			"transactionId":       request.Tx,
			"updatedAt":           now,
			"active":              true,
			"data":                request.Data,
		},
		"$setOnInsert": bson.M{
			"createdAt": now,
		},
	}
	//upsert
	result := sv.colQueue.FindOneAndUpdate(ctx, filter, upsert, options.FindOneAndUpdate().SetUpsert(true))
	if result.Err() != nil {
		// ErrNoDocuments means a new document was inserted, which is OK
		if result.Err() == mongo.ErrNoDocuments {
			return nil
		}
		return result.Err()
	}
	return nil
}

// read last item from queue
func (sv *QueueService) ReadFirstItemFromQueue(ctx context.Context, strategyUser *dto.StrategyUser) (*StrategyQueueItem, error) {
	//findoneandupdate updated_at
	filter := bson.M{
		"strategyId":          strategyUser.StrategyID,
		"walletAddress":       strings.ToLower(strategyUser.WalletAddress),
		"orchestratorAddress": strings.ToLower(strategyUser.OrchestratorAddress),
		"active":              true,
	}
	now := time.Now().UTC()
	//cập nhật updateAt để biết item trong queue có được quyệt qua
	update := bson.M{"$set": bson.M{"updatedAt": now}}
	result := sv.colQueue.FindOneAndUpdate(ctx, filter, update, options.FindOneAndUpdate().SetSort(bson.M{"createdAt": 1}))
	item := &StrategyQueueItem{}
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

// delete item from queue by tx
func (sv *QueueService) DeleteItemFromQueueByTx(ctx context.Context, transactionID string) error {
	_, err := sv.colQueue.UpdateOne(ctx, bson.M{"transactionId": transactionID}, bson.M{"$set": bson.M{"active": false, "updatedAt": time.Now().UTC()}})
	if err != nil {
		return err
	}
	return nil
}

// delete all item from queue by tx, update many
func (sv *QueueService) DeleteAllItemFromQueueByUser(ctx context.Context, strategyId, walletAddress, orchestratorAddress string) error {
	filter := bson.M{
		"strategyId":          strategyId,
		"walletAddress":       strings.ToLower(walletAddress),
		"orchestratorAddress": strings.ToLower(orchestratorAddress),
	}
	_, err := sv.colQueue.UpdateMany(ctx, filter, bson.M{"$set": bson.M{"active": false, "updatedAt": time.Now().UTC()}})
	if err != nil {
		return err
	}
	return nil
}
