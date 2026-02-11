package kafka

import (
	e "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/error"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/config/vault"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	vault_cfg "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/pubsub/config"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/pubsub/constant"
	srv_cfg "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill-kafka/v2/pkg/kafka"
	"github.com/ThreeDotsLabs/watermill/message"

	//"errors"
	"fmt"
	"strings"
	"time"
	//"sync"
)

type Kafka struct {
	publisher *kafka.Publisher
	topic     string
}

// Initial Publisher
func (pub *Kafka) Initial(vault *vault.Vault, vault_config_path string, args ...interface{}) *e.Error {
	log.Info("Initialing Kafka publisher...", "KAFKA")
	//
	if vault_config_path == "" {
		return e.New("Vault config path for Kafka is empty", "PUBLISHER")
	}
	//global  config path
	globalConfigMap := vault_cfg.GetConfig(vault, "pubsub/pub/kafka")
	var configMap map[string]string
	var publisherName string
	//read local config from args
	cfg := srv_cfg.ArgsToMapConfig(args)
	//
	event_path := ""
	if cfg != nil {
		//set Publisher name
		if val, ok := cfg["publisher_name"]; ok && len(val.(string)) > 0 {
			publisherName = utils.ItoString(cfg["publisher_name"])
		}
		if val, ok := cfg["event_path"]; ok && len(val.(string)) > 0 {
			event_path = utils.ItoString(val)
		}
	}
	// TODO: check name

	if event_path != "" && !strings.Contains(vault_config_path, "log_item_success") { //=>multi topic, config = .../pub/kafka/genral + .../pub/kafka/event(topic)
		//if event_path exist then load pub config from event path instead service path
		localConfigPath := vault_config_path + "/general"
		topicConfigPath := vault_config_path + "/" + event_path
		//broker, user, password config
		localConfigMap := vault_cfg.GetConfig(vault, localConfigPath)
		//only topic config
		topicConfigMap := vault_cfg.GetConfig(vault, topicConfigPath)
		//
		localConfigMap = vault_cfg.MergeConfig(localConfigMap, topicConfigMap)
		//merge global + local config
		configMap = vault_cfg.MergeConfig(globalConfigMap, localConfigMap)
	} else { //=> single topic all config in .../pub/pulsar
		localConfigMap := vault_cfg.GetConfig(vault, vault_config_path)
		//merge global + local config
		configMap = vault_cfg.MergeConfig(globalConfigMap, localConfigMap)
	}
	if !vault_cfg.ValidateConnectionInfo(configMap) {
		return e.New("Event Bus Brokers/Topics not found. Please help to check again !!!", "PUBLISHER")
	}
	//
	conf := NewProducerConfig(configMap)
	brokers_str := configMap["BROKERS"]
	topic := configMap["TOPIC"]
	pub.topic = topic
	//
	var err error
	brokers := utils.Explode(brokers_str, ",")
	pub.publisher, err = kafka.NewPublisher(
		kafka.PublisherConfig{
			Brokers:               brokers,
			Marshaler:             kafka.DefaultMarshaler{},
			OverwriteSaramaConfig: conf,
		},
		//watermill.NewStdLogger(false, false),
		nil,
	)
	//not production
	if err != nil {
		if log.LogMode() != 0 {
			data_cfg_str, err_c := utils.MapToJSONString(configMap)
			if err_c != nil {
				//log.ErrorF(err.Error(),"KAFKA_PUBLISHER_INITIAL")
				return e.New(err_c.Error(), "KAFKA_PUBLISHER_INIT")
			}
			//return errors.New(fmt.Sprintf("%s: %s",err.Error(),data_cfg_str))
			return e.New(fmt.Sprintf("%s: %s", err.Error(), data_cfg_str), "KAFKA")
		} else {
			return e.New(err.Error(), "KAFKA_PUBLISHER_INIT")
		}
	}
	log.Info(fmt.Sprintf("%s %s %s %s: %s", "Kafka publisher ", publisherName, " brokers: ", brokers_str+" | "+topic, " connected"), "KAFKA", "PUBLISHER")
	return nil
}

// publish message
func (pub *Kafka) Publish(data []byte, msgKey string) *e.Error {
	if pub.publisher == nil {
		return e.New("Publisher has nil")
	}
	msg := message.NewMessage(watermill.NewUUID(), data)
	err := pub.publisher.Publish(pub.topic, msg)
	if err != nil {
		return e.New(err.Error(), "KAFKA", "PUBLISHER")
	}
	return nil
}

// publish message
func (pub *Kafka) PublishAsync(data []byte, errorCh chan<- *e.Error, successChan chan<- string, msgKey string) {

}

func (pub *Kafka) SetDisableBlockIfQueueFull(v bool) {
}

func (pub *Kafka) SetMaxPendingMessages(v int) {
}

func (pub *Kafka) SetDisableBatching(v bool) {
}

func (pub *Kafka) SetBatchingMaxPublishDelay(v time.Duration) {
}

func (pub *Kafka) SetBatchingMaxMessages(v uint) {
}

func (pub *Kafka) SetBatchingMaxSize(v uint) {
}

func (pub *Kafka) SetBatcherBuilderType(v constant.BatcherBuilderType) {
}

func (pub *Kafka) SetPublisherSchema(v string) {
}

func (pub *Kafka) SetSendTimeout(v time.Duration) {
}

func (pub *Kafka) SetConnectionTimeout(v time.Duration) {
}

func (pub *Kafka) SetOperationTimeout(v time.Duration) {
}

func (pub *Kafka) SetKeepAliveInterval(v time.Duration) {
}

func (pub *Kafka) SetMaxConnectionPerBrokers(v int) {
}

func (pub *Kafka) SetCompressionType(v constant.CompressionType) {
}
func (pub *Kafka) SetCompressionLevel(v constant.CompressionLevel) {
}

func (pub *Kafka) SetHashScheme(v constant.HashingScheme) {
}

func (pub *Kafka) SetDisableMultiSchema(v bool) {
}

func (pub *Kafka) SetIsOnlyPushUid(v bool) {
}

func (pub *Kafka) GetPublisherSchema() interface{} {
	return nil
}

func (pub *Kafka) GetTopicName() string {
	return ""
}
