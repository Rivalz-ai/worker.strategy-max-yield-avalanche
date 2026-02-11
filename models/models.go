package models

import (
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/dto"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/queue"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
)

func LoadModels() map[string]interface{} {
	models := utils.Dictionary()
	models["histories_apy"] = &dto.APYHistory{}
	models["strategies"] = &dto.Strategy{}
	models["strategy_actions"] = &dto.StrategyAction{}
	models["strategy_event_log"] = &dto.EventLog{}
	models["strategy_users"] = &dto.StrategyUser{}
	models["assets"] = &dto.Asset{}
	models["strategy_steps"] = &dto.StrategyStep{}
	models["stats_agents"] = &dto.AgentStats{}
	models["strategy_queues"] = &queue.StrategyQueueItem{}
	models["strategy_queue_steps"] = &queue.StrategyStepQueueItem{}
	models["permission_actions"] = &dto.PermisionAction{}
	models["user_permissions"] = &dto.UserPermission{}
	return models
}
