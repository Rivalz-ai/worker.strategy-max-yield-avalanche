package repository

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/dto"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/options"
)

func (sv *Repository) GetAPY(ctx context.Context, token_address, pool_address string, chain_id int, protocol string) (float64, error) {
	fmt.Println("APRAverageLastHour", token_address, pool_address, chain_id, protocol)
	//query last 1 hour data from DB
	filter := bson.M{
		"tokenAddress": strings.ToLower(token_address),
		"poolAddress":  strings.ToLower(pool_address),
		"chainId":      chain_id,
		"protocol":     protocol,
		"createdAt":    bson.M{"$gte": time.Now().UTC().Add(-1 * time.Hour)},
	}
	sort := bson.M{"createdAt": -1}
	limit := int64(1000)
	cursor, err := sv.colHistoryAPY.Find(ctx, filter, options.Find().SetSort(sort).SetLimit(limit))
	if err != nil {
		return 0, err
	}
	var historyAPY []dto.APYHistory
	if err := cursor.All(ctx, &historyAPY); err != nil {
		return 0, err
	}
	fmt.Println("len historyAPY", len(historyAPY))
	if len(historyAPY) == 0 {
		return 0, nil
	}
	//avergate APYSupply
	avgAPYSupply := 0.0
	realLen := 0
	for _, history := range historyAPY {
		if history.APYSupply > 0 {
			avgAPYSupply += history.APYSupply
			realLen++
		}

	}
	if realLen == 0 {
		return 0, nil
	}
	avgAPYSupply /= float64(realLen)
	return avgAPYSupply, nil
}
