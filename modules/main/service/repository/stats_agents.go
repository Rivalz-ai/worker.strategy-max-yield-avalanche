package repository

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/dto"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

func (sv *Repository) UpdateAgentStatsByUserSupply(ctx context.Context, walletAddress string, amount string) error {
	logData := utils.Dictionary()
	logData["walletAddress"] = walletAddress
	logData["amount"] = amount
	log.Info("UpdateAgentStatsByUserSupply", "UpdateAgentStatsByUserSupply", logData)
	amount_dec, err := ConvertNumberToDecimal(amount, sv.wk.ENVConfig.AssetDecimal)
	if err != nil {
		log.Error("UpdateAgentStatsByUserSupply: "+err.Error(), "UpdateAgentStatsByUserSupply", walletAddress)
		return err
	}
	filter := bson.M{
		"walletAddress": walletAddress,
		"strategyId":    sv.wk.ENVConfig.StrategyId,
	}
	//totalSupplyAMount=current totalSupplyAMount+amount
	updateDoc := bson.M{
		"strategyName":   sv.wk.ENVConfig.StrategyName,
		"protocols":      []string{sv.wk.ENVConfig.Protocols[0], sv.wk.ENVConfig.Protocols[1], sv.wk.ENVConfig.Protocols[2]},
		"status":         "active",
		"withdrawAmount": 0.0,
	}
	//find
	agentStats, err := sv.FindAgentStats(ctx, walletAddress)
	if err != nil {
		log.Error("Find Agent Stats: "+err.Error(), "UpdateAgentStatsByUserSupply", walletAddress)
		return err
	}
	var updater bson.M
	opts := options.Update().SetUpsert(true)

	if agentStats == nil { //first time run stra
		updateDoc["totalSupplyAmmount"] = amount_dec
		updateDoc["currentPoolAmount"] = amount_dec
		updateDoc["yield"] = 0.0
		updateDoc["allRoundSupplyAmount"] = amount_dec
		updateDoc["volume"] = amount_dec
		updateDoc["createdAt"] = time.Now().UTC()
		updater = bson.M{"$set": updateDoc}
	} else { //existing
		if agentStats.Status == "inActive" {
			//khi start round stra mới tránh cộng dồn round cũ
			updateDoc["totalSupplyAmmount"] = amount_dec
			updateDoc["currentPoolAmount"] = amount_dec
			updateDoc["yield"] = 0.0
			updateDoc["createdAt"] = time.Now().UTC()
			updater = bson.M{
				"$set": updateDoc,
				"$inc": bson.M{
					"allRoundSupplyAmount": amount_dec,
					"volume":               amount_dec,
				},
			}
		} else {
			updateDoc["updatedAt"] = time.Now().UTC()
			updater = bson.M{
				"$set": updateDoc,
				"$inc": bson.M{
					"currentPoolAmount":    amount_dec,
					"totalSupplyAmmount":   amount_dec,
					"allRoundSupplyAmount": amount_dec,
					"volume":               amount_dec,
				},
			}
		}
	}

	_, err = sv.colAgentStats.UpdateOne(ctx, filter, updater, opts)
	if err != nil {
		log.Error("UpdateAgentStatsBySupply: "+err.Error(), "UpdateAgentStatsBySupply", walletAddress)
		return err
	}
	return nil
}

func (sv *Repository) UpdateAgentStatsByWorkerSupply(ctx context.Context, walletAddress string, amount string) error {
	amount_dec, err := ConvertNumberToDecimal(amount, sv.wk.ENVConfig.AssetDecimal)
	if err != nil {
		log.Error("UpdateAgentStatsByWorkerSupply: "+err.Error(), "UpdateAgentStatsByWorkerSupply", walletAddress)
		return err
	}
	//
	filter := bson.M{
		"walletAddress": walletAddress,
		"strategyId":    sv.wk.ENVConfig.StrategyId,
	}
	//volume + = amount_dec
	updater := bson.M{"$inc": bson.M{"volume": amount_dec}}
	_, err = sv.colAgentStats.UpdateOne(ctx, filter, updater)
	if err != nil {
		log.Error("UpdateAgentStatsByWorkerSupply: "+err.Error(), "UpdateAgentStatsByWorkerSupply", walletAddress)
		return err
	}
	return nil
}

// amount0, amount1 đã được tính + vào phần sót trong ví
func (sv *Repository) UpdateAgentStatsByUserWithdraw(ctx context.Context, walletAddress string, amount string) error {
	amount_dec, err := ConvertNumberToDecimal(amount, sv.wk.ENVConfig.AssetDecimal)
	if err != nil {
		log.Error("UpdateAgentStatsByUserWithdraw: "+err.Error(), "UpdateAgentStatsByUserWithdraw", walletAddress)
		return err
	}
	//find agent
	agentStats, err := sv.FindAgentStats(ctx, walletAddress)
	if err != nil {
		log.Error("Find Agent Stats: "+err.Error(), "UpdateAgentStatsByUserWithdraw", walletAddress)
		return err
	}
	if agentStats == nil {
		log.Error("Agent Stats is nil", "UpdateAgentStatsByUserWithdraw", walletAddress)
		return errors.New("agent stats is nil")
	}
	//
	filter := bson.M{
		"walletAddress": walletAddress,
		"strategyId":    sv.wk.ENVConfig.StrategyId,
	}
	updateDoc := bson.M{
		"withdrawAmount":    amount_dec,
		"yield":             amount_dec - agentStats.TotalSupplyAmmount,
		"currentPoolAmount": 0.0,
		"status":            "inActive",
		"updatedAt":         time.Now().UTC(),
	}
	//fix old data
	totalYieldInc := amount_dec - agentStats.TotalSupplyAmmount
	if agentStats.TotalSupplyAmmount <= 0 {
		updateDoc["totalSupplyAmmount"] = amount_dec
		updateDoc["strategyName"] = sv.wk.ENVConfig.StrategyName
		updateDoc["protocols"] = []string{sv.wk.ENVConfig.Protocols[0], sv.wk.ENVConfig.Protocols[1], sv.wk.ENVConfig.Protocols[2]}
		totalYieldInc = 0.0 // Không cộng totalYield nếu TotalSupplyAmmount <= 0
	}
	opts := options.Update().SetUpsert(true)
	updater := bson.M{"$set": updateDoc, "$inc": bson.M{"totalYield": totalYieldInc}}
	_, err = sv.colAgentStats.UpdateOne(ctx, filter, updater, opts)
	if err != nil {
		log.Error("UpdateAgentStatsByUserWithdraw: "+err.Error(), "UpdateAgentStatsByUserWithdraw", walletAddress)
		return err
	}
	return nil
}

func (sv *Repository) UpdateAgentStatsByWorkerWithdraw(ctx context.Context, walletAddress string, amount string) error {
	amount_dec, err := ConvertNumberToDecimal(amount, sv.wk.ENVConfig.AssetDecimal)
	if err != nil {
		log.Error("UpdateAgentStatsByWorkerWithdraw: "+err.Error(), "UpdateAgentStatsByWorkerWithdraw", walletAddress)
		return err
	}

	//find agent
	agentStats, err := sv.FindAgentStats(ctx, walletAddress)
	if err != nil {
		log.Error("Find Agent Stats: "+err.Error(), "UpdateAgentStatsByWorkerWithdraw", walletAddress)
		return err
	}
	//
	filter := bson.M{
		"walletAddress": walletAddress,
		"strategyId":    sv.wk.ENVConfig.StrategyId,
	}
	//fix old data
	var totalYieldInc float64
	if agentStats == nil {
		log.Error("Agent Stats is nil", "UpdateAgentStatsByWorkerWithdraw", walletAddress)
		totalYieldInc = 0.0
	} else {
		totalYieldInc = amount_dec - agentStats.TotalSupplyAmmount
	}
	updateDoc := bson.M{
		"yield":             totalYieldInc,
		"currentPoolAmount": amount_dec,
	}
	if agentStats == nil || agentStats.TotalSupplyAmmount <= 0 {
		updateDoc["totalSupplyAmmount"] = amount_dec
		updateDoc["strategyName"] = sv.wk.ENVConfig.StrategyName
		updateDoc["protocols"] = []string{sv.wk.ENVConfig.Protocols[0], sv.wk.ENVConfig.Protocols[1], sv.wk.ENVConfig.Protocols[2]}
		updateDoc["status"] = "active"
		totalYieldInc = 0.0 // Không cộng totalYield nếu agentStats nil hoặc TotalSupplyAmmount <= 0
	}
	opts := options.Update().SetUpsert(true)
	updater := bson.M{"$set": updateDoc, "$inc": bson.M{"totalYield": totalYieldInc}}
	_, err = sv.colAgentStats.UpdateOne(ctx, filter, updater, opts)
	if err != nil {
		log.Error("UpdateAgentStatsByWorkerWithdraw: "+err.Error(), "UpdateAgentStatsByWorkerWithdraw", walletAddress)
		return err
	}
	return nil
}
func (sv *Repository) FindAgentStats(ctx context.Context, walletAddress string) (*dto.AgentStats, error) {
	filter := bson.M{
		"walletAddress": walletAddress,
		"strategyId":    sv.wk.ENVConfig.StrategyId,
	}
	agentStats := &dto.AgentStats{}
	err := sv.colAgentStats.FindOne(ctx, filter).Decode(agentStats)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return nil, nil
		}
		return nil, err
	}
	return agentStats, nil
}

func ConvertNumberToDecimal(amount string, assetDecimal int) (float64, error) {
	amount_float := utils.StringToFloat64(amount)
	if amount_float <= 0 {
		return 0, errors.New("amount is 0")
	}
	decimal := math.Pow(10, float64(assetDecimal))
	amount_float = amount_float / float64(decimal)
	return amount_float, nil
}

func (sv *Repository) ConvertNumberToDecimal(amount string, assetDecimal int) (float64, error) {
	amount_float := utils.StringToFloat64(amount)
	if amount_float <= 0 {
		return 0, errors.New("amount is 0")
	}
	decimal := math.Pow(10, float64(assetDecimal))
	amount_float = amount_float / float64(decimal)
	return amount_float, nil
}
