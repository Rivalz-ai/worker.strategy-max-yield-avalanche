package pubsub

import (
	"time"

	e "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/error"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/config/vault"
	cfg "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/pubsub/config"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/pubsub/constant"
	kafka_pub "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/pubsub/kafka"
	pulsar_pub "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/pubsub/pulsar"
	srv_cfg "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	//"fmt"
	//"sync"
)

type IPublisher interface {
	// Initial group
	//vault_config_path: [service|worker]/pub/pulsar
	// 1. single topic
	// [service|worker]/pub/pulsar
	// 2. multi-topic
	//    [service|worker]/pub/pulsar/general
	//    [service|worker]/pub/pulsar/<topic-name>
	Initial(vault *vault.Vault, vault_config_path string, args ...interface{}) *e.Error

	// Get group
	GetPublisherSchema() interface{}
	GetTopicName() string

	// Set group
	SetDisableBlockIfQueueFull(v bool)
	SetMaxPendingMessages(v int)
	SetDisableBatching(v bool)
	SetBatchingMaxPublishDelay(v time.Duration)
	SetBatchingMaxMessages(v uint)
	SetBatchingMaxSize(v uint)
	SetBatcherBuilderType(v constant.BatcherBuilderType)
	SetPublisherSchema(v string)
	SetConnectionTimeout(v time.Duration)
	SetOperationTimeout(v time.Duration)
	SetKeepAliveInterval(v time.Duration)
	SetMaxConnectionPerBrokers(v int)
	SetDisableMultiSchema(v bool)
	SetCompressionType(v constant.CompressionType)
	SetCompressionLevel(v constant.CompressionLevel)
	SetHashScheme(v constant.HashingScheme)

	// Publish group
	Publish(data []byte, msgKey string) *e.Error
	PublishAsync(data []byte, errorCh chan<- *e.Error, successChan chan<- string, msgKey string)
	SetIsOnlyPushUid(v bool)
}

// init publisher with vault path config: <service>/pub/
func NewPublisher(vault *vault.Vault, vault_config_path string, args ...interface{}) (IPublisher, *e.Error) {
	arg_cfg := srv_cfg.ArgsToMapConfig(args)
	pubsubType := cfg.GetPubSubType(vault)
	//priority from args config higher vault
	if val, ok := arg_cfg["pub_type"]; ok && len(val.(string)) > 0 {
		pubsubType = utils.ItoString(arg_cfg["pub_type"])
	}
	var publisher IPublisher

	switch pubsubType {
	case "pulsar":
		publisher = &pulsar_pub.Pulsar{}
	case "kafka":
		publisher = &kafka_pub.Kafka{}
	default:
		return nil, e.New("Vault config for type publisher is empty", "PUBLISHER")
	}
	err := publisher.Initial(vault, vault_config_path, args...)
	if err != nil {
		panic("Publisher Init: " + err.Msg())
		return nil, err
	}
	return publisher, nil
}
