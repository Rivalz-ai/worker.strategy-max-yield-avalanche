package repository

import (
	"context"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/dto"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func (sv *Repository) GetStrategyByID(ctx context.Context, strategyID string) (*dto.Strategy, error) {
	strategyUser := &dto.Strategy{}
	objectID, err := primitive.ObjectIDFromHex(strategyID)
	if err != nil {
		return nil, err
	}
	filter := bson.M{
		"_id": objectID,
	}
	err = sv.colStrategy.FindOne(ctx, filter).Decode(strategyUser)
	if err != nil {
		return nil, err
	}
	return strategyUser, nil
}
