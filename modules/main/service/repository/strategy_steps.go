package repository

import (
	"context"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/dto"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func (sv *Repository) FindStep(ctx context.Context, strategyId, key string) (*dto.StrategyStep, error) {
	filter := bson.M{
		"strategyId": strategyId,
		//"actionType": action,
		"key": key,
	}
	step := &dto.StrategyStep{}
	err := sv.colStrategyStep.FindOne(ctx, filter).Decode(step)
	if err != nil {
		log.Error("Find Step: "+err.Error(), "findStep", filter)
		return nil, err
	}
	permisionAction := &dto.PermisionAction{}
	actionIdObject, err := primitive.ObjectIDFromHex(step.PermissionActionId)
	if err != nil {
		return nil, err
	}
	err = sv.colPermisionAction.FindOne(ctx, bson.M{"_id": actionIdObject}).Decode(permisionAction)
	if err != nil {
		log.Error("Find Permision Action: "+err.Error(), "findStep", filter)
		return nil, err
	}
	step.ActionTarget = permisionAction.ActionTarget
	return step, nil
}
func (sv *Repository) FindStepID(ctx context.Context, strategyId, action string) string {
	filter := bson.M{
		"strategyId": strategyId,
		"actionType": action,
	}
	step := &dto.StrategyStep{}
	err := sv.colStrategyStep.FindOne(ctx, filter).Decode(step)
	if err != nil {
		return ""
	}
	return step.ID.Hex()
}
