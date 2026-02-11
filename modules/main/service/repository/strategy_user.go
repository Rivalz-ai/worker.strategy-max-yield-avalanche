package repository

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/dto"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
)

func (sv *Repository) LoadUserStrategies(ctx context.Context, walletAddress, orchestratorAddress string) ([]dto.StrategyUser, error) {
	strategyUsers := []dto.StrategyUser{}
	//query by name and status = active
	filter := bson.M{
		"strategyId": sv.wk.ENVConfig.StrategyId,
		"status":     "active",
	}
	env := os.Getenv("ENV")
	if env == "local" {
		walletAddress = strings.ToLower("0xd7c59312e35bc39c6e87d2cf95db701cec46579d")
	}
	//for debug only
	if walletAddress != "" {
		filter["walletAddress"] = strings.ToLower(walletAddress)
	}
	fmt.Printf("filter: %+v\n", filter)
	//find all
	result, err := sv.colStrategyUser.Find(ctx, filter)
	if err != nil {
		log.Error("Get Strategy User: "+err.Error(), "GetStrategyUser", sv.wk.ENVConfig.StrategyId)
		return nil, err
	}
	//decode result to strategyUsers
	err = result.All(ctx, &strategyUsers)
	if err != nil {
		log.Error("Get Strategy User: "+err.Error(), "GetStrategyUser", sv.wk.ENVConfig.StrategyId)
		return nil, err
	}
	return strategyUsers, nil

}

func (sv *Repository) GetUserStrategy(ctx context.Context, walletAddress, orchestratorAddress string) (*dto.StrategyUser, error) {
	strategyUser := &dto.StrategyUser{}
	filter := bson.M{
		"strategyId":          sv.wk.ENVConfig.StrategyId,
		"walletAddress":       strings.ToLower(walletAddress),
		"orchestratorAddress": strings.ToLower(orchestratorAddress),
	}
	err := sv.colStrategyUser.FindOne(ctx, filter).Decode(strategyUser)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return nil, nil
		}
		log.Error("Get User Strategy: "+err.Error(), "GetUserStrategy", walletAddress, orchestratorAddress)
		return nil, err
	}
	return strategyUser, nil

}
func (sv *Repository) UpdatetrategyUserStatus(ctx context.Context, strategyID, walletAddress, status string, args ...interface{}) error {
	reason := ""
	if len(args) > 0 {
		reason = args[0].(string)
	}
	_, err := sv.colStrategyUser.UpdateOne(ctx, bson.M{"strategyId": strategyID, "walletAddress": walletAddress}, bson.M{"$set": bson.M{"status": status, "reason": reason}})
	if err != nil {
		log.Error("Update "+status+" Strategy User: "+err.Error(), "UpdateInactiveStrategyUser", strategyID)
		return err
	}
	return nil
}
func (sv *Repository) UpdateUserStrategyTokenID(ctx context.Context, walletAddress string, strategyId string, tokenIds []int) error {
	logData := utils.Dictionary()
	logData["walletAddress"] = walletAddress
	logData["strategyId"] = strategyId
	//set tokenIds
	_, err := sv.colStrategyUser.UpdateOne(ctx, bson.M{"walletAddress": strings.ToLower(walletAddress), "strategyId": strategyId}, bson.M{"$set": bson.M{"tokenIds": tokenIds}})
	if err != nil {
		log.Error("Update User Strategy Token ID: "+err.Error(), "UpdateUserStrategyTokenID", logData)
		return err
	}

	return nil
}

func (sv *Repository) ClearUserStrategyTokenID(ctx context.Context, walletAddress string, strategyId string) error {
	logData := utils.Dictionary()
	logData["walletAddress"] = walletAddress
	logData["strategyId"] = strategyId
	//set tokenIds
	_, err := sv.colStrategyUser.UpdateOne(ctx, bson.M{"walletAddress": strings.ToLower(walletAddress), "strategyId": strategyId}, bson.M{"$set": bson.M{"tokenIds": []int{}}})
	if err != nil {
		log.Error("Clear Token ID: "+err.Error(), "ClearTokenID", logData)
		return err
	}

	return nil
}

func (sv *Repository) AppendUserStrategyTokenID(ctx context.Context, walletAddress string, strategyId string, tokenId int) error {
	logData := utils.Dictionary()
	logData["walletAddress"] = walletAddress
	logData["strategyId"] = strategyId
	logData["tokenId"] = tokenId
	//append in mongo db, set field tokenIds = append(tokenIds, tokenId)
	_, err := sv.colStrategyUser.UpdateOne(ctx, bson.M{"walletAddress": strings.ToLower(walletAddress), "strategyId": strategyId}, bson.M{"$push": bson.M{"tokenIds": tokenId}})
	if err != nil {
		log.Error("Update User Strategy Token ID: "+err.Error(), "UpdateUserStrategyTokenID", logData)
		return err
	}
	return nil
}
func (sv *Repository) UpdateStrategyUserStatus(ctx context.Context, strategyID, walletAddress, status string) error {
	logData := utils.Dictionary()
	logData["strategyID"] = strategyID
	logData["walletAddress"] = walletAddress
	logData["status"] = status
	_, err := sv.colStrategyUser.UpdateOne(ctx, bson.M{"strategyId": strategyID, "walletAddress": walletAddress}, bson.M{"$set": bson.M{"status": status}})
	if err != nil {
		log.Error("Update "+status+" Strategy User: "+err.Error(), "UpdateStrategyUserStatus", logData)
		return err
	}
	return nil
}
