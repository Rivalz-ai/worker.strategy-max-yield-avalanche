package pubsub

import (
	e "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/error"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/event"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/config/vault"
	cfg "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/pubsub/config"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/pubsub/constant"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/pubsub/kafka"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/pubsub/pulsar"
	srv_cfg "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	//"fmt"
)

type ISubscriber interface {
	// Initial group
	Initial(vault *vault.Vault, vault_service_config_path string, worker_name string, processCallbackFn event.ConsumeFn, args ...interface{}) *e.Error

	// Set call back function
	WithCallBackFn(fn event.ConsumeFn)

	// Get group
	GetTopicName() string
	GetConsumerSchema() interface{}
	GetRetryEnable() bool

	// Set group
	// SetNoAck(no_ack bool)
	SetNoInject(no_inject bool)
	// SetNoCache(no_cache bool)
	// SetPushlisher(fn pul.RePushFn)
	// SetPushlisherForRetryDeleteRedis(fn pul.RetryDeleteRedisPushFn)
	SetSubscriptionType(v constant.ConsumerType)
	SetSubscriptionInitialPosition(v string)
	SetReceiverQueueSize(v int)
	SetConsumerSchema(v string)
	SetDQLConfig(retryLetterTopic, deadLetterTopic string, maxDeliveries uint32)
	SetRetryEnable(v bool)
	SetLogGeneralSuccess(v bool)
	SetLogSuccess(v bool)
	SetLogFail(v bool)
	SetNoUseRetry(v bool)
	SetSubscriptionName(v string)
	// Consume group
	Consume() *e.Error

	Clean()
}

func NewSubscriber(vault *vault.Vault, vault_config_path string, worker_name string, processCallbackFn event.ConsumeFn, args ...interface{}) (ISubscriber, *e.Error) {
	arg_cfg := srv_cfg.ArgsToMapConfig(args)
	pubsubType := cfg.GetPubSubType(vault)
	//priority from args config higher vault
	if val, ok := arg_cfg["sub_type"]; ok && len(val.(string)) > 0 {
		pubsubType = utils.ItoString(arg_cfg["sub_type"])
	}
	switch pubsubType {
	case "pulsar":
		subscriber := &pulsar.Subscriber{}
		err := subscriber.Initial(vault, vault_config_path, worker_name, processCallbackFn, args...)
		if err != nil {
			panic("Pulsar Subscriber Init: " + err.Msg())
			return nil, err
		}
		return subscriber, nil
	case "kafka":
		subscriber := &kafka.Subscriber{}
		err := subscriber.Initial(vault, vault_config_path, worker_name, processCallbackFn, args...)
		if err != nil {
			panic("Kafka Subscriber Init: " + err.Msg())
			return nil, err
		}
		return subscriber, nil
	default:
		return nil, e.New("Vault config for type subscriber is empty", "SUBSCRIBER")
	}
	return nil, e.New("Pubsub type not support", "SUBSCRIBER")
}
