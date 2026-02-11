package repository

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/dto"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

func (sv *Repository) GetLastActionInstance(ctx context.Context, userStrategy *dto.StrategyUser, key string) (*dto.StrategyAction, error) {
	if userStrategy == nil {
		return nil, errors.New("userStrategy is nil")
	}
	actionHistory := &dto.StrategyAction{}
	//query by strategy_id and action_type = supply or withdraw
	filter := bson.M{
		"strategyId":    userStrategy.StrategyID,
		"walletAddress": strings.ToLower(userStrategy.WalletAddress),
		"account":       strings.ToLower(userStrategy.OrchestratorAddress),
		"status":        "success",
	}
	if key != "" {
		filter["key"] = key
	}

	fmt.Printf("filter: %v\n", filter)
	//sort by created_at desc and limit 1
	sort := bson.M{"createdAt": -1}
	//findOneAndUpdate updated_at
	err := sv.colStrategyAction.FindOne(ctx, filter, options.FindOne().SetSort(sort)).Decode(actionHistory)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return nil, nil
		}
		log.Error("Get Last Action: "+err.Error(), "GetLastAction", userStrategy)
		return nil, err
	}
	return actionHistory, nil
}
func (sv *Repository) GetLastActionInstanceByAction(ctx context.Context, userStrategy *dto.StrategyUser, filterAction string) (*dto.StrategyAction, error) {
	if userStrategy == nil {
		return nil, errors.New("userStrategy is nil")
	}
	actionHistory := &dto.StrategyAction{}
	//query by strategy_id and action_type = supply or withdraw
	filter := bson.M{
		"strategyId":    userStrategy.StrategyID,
		"walletAddress": strings.ToLower(userStrategy.WalletAddress),
		"account":       strings.ToLower(userStrategy.OrchestratorAddress),
		"status":        "success",
		"action":        filterAction,
	}
	fmt.Printf("filter: %v\n", filter)
	//sort by created_at desc and limit 1
	sort := bson.M{"createdAt": -1}
	//findOneAndUpdate updated_at
	err := sv.colStrategyAction.FindOne(ctx, filter, options.FindOne().SetSort(sort)).Decode(actionHistory)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return nil, nil
		}
		log.Error("Get Last Action By Action: "+err.Error(), "GetLastActionByAction", filter)
		return nil, err
	}
	return actionHistory, nil
}

func (sv *Repository) AddActionInstance(ctx context.Context, actionHistory dto.StrategyAction) error {
	_, err := sv.colStrategyAction.InsertOne(ctx, actionHistory)
	if err != nil {
		log.Error("Add Last Action: "+err.Error(), "AddLastAction", actionHistory)
		return err
	}
	return nil
}
func (sv *Repository) updateActionInstance(ctx context.Context, id, tx_hash, supper_tx_hash string, status, errLog string) error {
	//load action
	updateData := bson.M{
		"status":       status,
		"txHash":       tx_hash,
		"supperTxHash": supper_tx_hash,
	}
	if errLog != "" {
		updateData["errLog"] = errLog
	}
	objectID, err := primitive.ObjectIDFromHex(id)
	if err != nil {
		log.Error("Update Action Instance: "+err.Error(), "UpdateActionInstance", id)
		return err
	}
	//update with id and status in [failed,processing]
	_, err = sv.colStrategyAction.UpdateOne(ctx, bson.M{"_id": objectID, "status": bson.M{"$in": []string{"failed", "processing"}}}, bson.M{"$set": updateData})
	if err != nil {
		log.Error("Update Action Instance: "+err.Error(), "UpdateActionInstance", id)
		return err
	}
	return nil
}

func (sv *Repository) GetLastActionInstanceMultiFilterAction(ctx context.Context, userStrategy *dto.StrategyUser, filterActions []string) (*dto.StrategyAction, error) {
	if userStrategy == nil {
		return nil, errors.New("userStrategy is nil")
	}
	actionHistory := &dto.StrategyAction{}
	//query by strategy_id and action_type = supply or withdraw
	filter := bson.M{
		"strategyId":    userStrategy.StrategyID,
		"walletAddress": strings.ToLower(userStrategy.WalletAddress),
		"account":       strings.ToLower(userStrategy.OrchestratorAddress),
		"status":        "success",
	}
	if len(filterActions) > 0 {
		filter["action"] = bson.M{"$in": filterActions}
	}

	fmt.Printf("filter: %v\n", filter)
	//sort by created_at desc and limit 1
	sort := bson.M{"createdAt": -1}
	//findOneAndUpdate updated_at
	err := sv.colStrategyAction.FindOne(ctx, filter, options.FindOne().SetSort(sort)).Decode(actionHistory)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return nil, nil
		}
		log.Error("Get Last Action: "+err.Error(), "GetLastAction", userStrategy)
		return nil, err
	}
	return actionHistory, nil
}
func (sv *Repository) UpdateActionInstanceWithdraw(ctx context.Context, id, tx_hash, supper_tx_hash string, currentTokenId int, tokenIds, doneTokenIds []int, status, errLog string, assets *[]dto.AssetList) error {
	if status == "success" {
		if !utils.ContainsInt(doneTokenIds, currentTokenId) {
			doneTokenIds = append(doneTokenIds, currentTokenId)
		}
	}
	updateData := bson.M{
		"status":       status,
		"txHash":       tx_hash,
		"supperTxHash": supper_tx_hash,
	}
	if errLog != "" {
		updateData["errLog"] = errLog
	}
	if len(tokenIds) > 0 {
		updateData["data.tokenIds"] = tokenIds
	}
	if len(doneTokenIds) > 0 {
		updateData["data.doneTokenIds"] = doneTokenIds
	}
	if currentTokenId > 0 {
		updateData["data.currentTokenId"] = currentTokenId
	}
	if assets != nil {
		updateData["assets"] = *assets
	}
	objectID, err := primitive.ObjectIDFromHex(id)
	if err != nil {
		log.Error("Update Action Instance: "+err.Error(), "UpdateActionInstance", id)
		return err
	}
	//update khi status hiện tại là processing hoạc failed
	_, err = sv.colStrategyAction.UpdateOne(ctx, bson.M{"_id": objectID, "status": bson.M{"$in": []string{"processing", "failed"}}}, bson.M{"$set": updateData})
	if err != nil {
		log.Error("Update Action Instance: "+err.Error(), "UpdateActionInstance", id)
		return err
	}
	return nil
}
