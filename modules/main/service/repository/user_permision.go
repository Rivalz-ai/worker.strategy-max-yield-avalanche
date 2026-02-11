package repository

import (
	"context"
	"strings"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/dto"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
)

func (sv *Repository) CheckUserGrantPermissionOnPool(ctx context.Context, walletAddress, orchestratorAddress, poolAddress string) (bool, error) {
	userPermission := &dto.UserPermission{}
	//query by name and status = active
	filter := bson.M{
		"strategyId":          sv.wk.ENVConfig.StrategyId,
		"walletAddress":       strings.ToLower(walletAddress),
		"orchestratorAddress": strings.ToLower(orchestratorAddress),
		"actionTarget":        bson.M{"$in": []string{"*", strings.ToLower(poolAddress)}},
		"status":              "active",
		"chainId":             sv.wk.ENVConfig.ChainId,
		//"isEnable":            true,
	}
	err := sv.colUserPermission.FindOne(ctx, filter).Decode(userPermission)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return false, nil
		}
		return false, err
	}
	return true, nil

}
