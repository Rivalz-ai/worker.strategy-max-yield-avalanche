package repository

import (

	//"github.com/KOPs-ai/worker-strategy.hyperevm-prjx/platform/db/mongo"
	"os"
	"time"

	"go.mongodb.org/mongo-driver/mongo"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/worker"
)

type Repository struct {
	wk                 *worker.Worker
	colStrategy        *mongo.Collection
	colStrategyUser    *mongo.Collection
	colStrategyAction  *mongo.Collection
	colEventLog        *mongo.Collection
	colHistoryAPY      *mongo.Collection
	colAsset           *mongo.Collection
	colStrategyStep    *mongo.Collection
	colAgentStats      *mongo.Collection
	colPermisionAction *mongo.Collection
	colUserPermission  *mongo.Collection
}

func (sv *Repository) Init(wk *worker.Worker) {
	sv.wk = wk
	sv.colEventLog = sv.wk.Mgo.Cols["strategy_event_log"].GetCollection()
	sv.colStrategy = sv.wk.Mgo.Cols["strategies"].GetCollection()
	sv.colStrategyUser = sv.wk.Mgo.Cols["strategy_users"].GetCollection()
	sv.colStrategyAction = sv.wk.Mgo.Cols["strategy_actions"].GetCollection()
	sv.colHistoryAPY = sv.wk.Mgo.Cols["histories_apy"].GetCollection()
	sv.colAsset = sv.wk.Mgo.Cols["assets"].GetCollection()
	sv.colStrategyStep = sv.wk.Mgo.Cols["strategy_steps"].GetCollection()
	sv.colAgentStats = sv.wk.Mgo.Cols["stats_agents"].GetCollection()
	sv.colPermisionAction = sv.wk.Mgo.Cols["permission_actions"].GetCollection()
	sv.colUserPermission = sv.wk.Mgo.Cols["user_permissions"].GetCollection()
	env := os.Getenv("ENV")
	if env == "local" {
		sv.wk.ENVConfig.RebalanceInterval = 1 * time.Second
	}
}
