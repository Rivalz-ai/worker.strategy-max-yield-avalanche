package pulsar

import (
	"context"
	"fmt"
	"strings"
	"time"

	e "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/error"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/config/vault"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/encrypt"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	vault_cfg "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/pubsub/config"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/pubsub/constant"
	srv_cfg "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	"github.com/apache/pulsar-client-go/pulsar"
	//"sync"
)

type Pulsar struct {
	publisher     pulsar.Producer
	clientCfg     pulsar.ClientOptions
	producerCfg   pulsar.ProducerOptions
	configMap     map[string]string
	topic         string
	schema        pulsar.Schema
	isOnlyPushUid bool
}

/*
-vault_config_path:
 1. single topic
    [service|worker]/pub/pulsar
 2. multi-topic
    [service|worker]/pub/pulsar/general
    [service|worker]/pub/pulsar/<topic-name-1>
    [service|worker]/pub/pulsar/<topic-name-2>

args[0]: map[string]interface{}
-publisher_name : uniqueue id of publisher: worker + hostname
-pub_schema: map[string]string schema of publisher, key of map = topic name on Vault || string
-event_path:
  - if event_path !="" then will load vault config from service_path_config
  - else will load vault config from service_path_config+/event_path

-batcher_builder_type
*/
func (pub *Pulsar) Initial(vault *vault.Vault, vault_config_path string, args ...interface{}) *e.Error {
	log.Info("Initialing Pulsar publisher config...", "PULSAR")
	if vault_config_path == "" {
		return e.New("Vault config path for Pulsar is empty", "PUBLISHER")
	}
	//global  config path
	globalConfigMap := vault_cfg.GetConfig(vault, "pubsub/pub/pulsar/general")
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

	if event_path != "" && !strings.Contains(vault_config_path, "log_item_success") { //=>multi topic, config = .../pub/pulsar/genral + .../pub/pulsar/event(topic)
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
	//fmt.Printf("%+v\r\n",configMap)
	compress_type := configMap["COMPRESS_TYPE"]
	//fmt.Println("compress_type: ",compress_type)
	if compress_type == "LZ4" || compress_type == "ZLib" || compress_type == "ZSTD" {
		pub.SetCompressionType(constant.LZ4)
		pub.SetCompressionLevel(constant.Faster)
	}
	//set schema
	if cfg != nil {
		if cfg["pub_schema"] != nil {
			// schema = map => multi schema
			schemaMap, err := utils.ItoDictionaryS(cfg["pub_schema"])
			if err != nil {
				//single schema
				schema := utils.ItoString(cfg["pub_schema"])
				if schema == "" {
					log.Warn(err.Error(), "CONVERT_INTERFACE_STRING")
				} else {
					pub.SetPublisherSchema(schema)
				}
			} else {
				if schema, ok := schemaMap[event_path]; ok {
					pub.SetPublisherSchema(schema)
				}
			}
		}

		if cfg["batcher_builder_type"] != nil {
			pub.SetBatcherBuilderType(cfg["batcher_builder_type"].(constant.BatcherBuilderType))
		}
		if cfg["compression_type"] != nil {
			pub.SetCompressionType(cfg["compression_type"].(constant.CompressionType))
		}
		if cfg["compression_level"] != nil {
			pub.SetCompressionLevel(cfg["compression_level"].(constant.CompressionLevel))
		}
	}
	//set default schema if user do not pass schema
	if pub.producerCfg.Schema == nil {
		pub.SetPublisherSchema(EventSchema)
	}
	//
	//check if publish to multi topic => ../pub/pulsar is path (contains multi object)
	/*isPath, err := vault.CheckPathExist(vault_config_path)
	if err != nil {
		log.Error(err.Msg(),err.Key(),err.Data())
		return err
	}
	isItem,err:=vault.CheckItemExist(vault_config_path)
	if err != nil {
		log.Error(err.Msg(),err.Key(),err.Data())
		return err
	}
	if isPath==false && isItem==false{
		log.Error("Publisher path config not exist","CHECK_PUBLISHER_PATH",vault_config_path)
		return err
	}
	*/
	//

	err := pub.setClientCfg(configMap)
	if err != nil {
		log.Error(err.Msg(), err.Data(), err.Key())
		return err
	}
	pub.setProducerCfg(configMap)

	//

	pub.topic = configMap["TOPIC"]
	pub.schema = pub.producerCfg.Schema
	pub.configMap = configMap

	client, errN := pulsar.NewClient(pub.clientCfg)
	if errN != nil {
		return errorHandler(pub.configMap, errN.Error())
	}

	publisher, errN := client.CreateProducer(pub.producerCfg)
	if errN != nil {
		return errorHandler(pub.configMap, errN.Error())
	}

	pub.publisher = publisher

	if len(publisherName) > 0 {
		publisherName = fmt.Sprintf("[%s]", utils.ItoString(publisherName))
	}
	log.Info(fmt.Sprintf("%s %s %s %s: %s", "Pulsar publisher ", publisherName, " brokers: ", pub.configMap["BROKERS"]+" | "+pub.configMap["TOPIC"], " connected"), "PUBLISHER")
	return nil
}

// publish message
func (pub *Pulsar) Publish(data []byte, msgKey string) *e.Error {
	//if pub.schema == nil, then return message only inside  NewProducerMessage
	msg := pub.NewProducerMessage(data, msgKey)
	_, err := pub.publisher.Send(context.Background(), msg)
	if err != nil {
		return e.NewErr(err, "PUBLISHER")
	}
	return nil
}

// publish message
func (pub *Pulsar) PublishAsync(data []byte, errorCh chan<- *e.Error, successChan chan<- string, msgKey string) {
	msg := pub.NewProducerMessage(data, msgKey)
	pub.publisher.SendAsync(context.Background(), msg, func(id pulsar.MessageID, message *pulsar.ProducerMessage, err error) {
		if err != nil && errorCh != nil {
			errorCh <- e.New(err.Error(), encrypt.HashMD5(string(message.Payload)))
		} else if successChan != nil {
			successChan <- encrypt.HashMD5(string(message.Payload))
		}

	})
}
func (pub *Pulsar) NewProducerMessage(payload []byte, msgKey string) *pulsar.ProducerMessage {
	conf := pulsar.ProducerMessage{
		Payload: payload,
	}

	if pub.schema != nil {
		conf.Schema = pub.schema
	}

	if msgKey != "" {
		conf.Key = msgKey
	}

	return &conf
}
func (pub *Pulsar) SetDisableBlockIfQueueFull(v bool) {
	pub.producerCfg.DisableBlockIfQueueFull = v
}

func (pub *Pulsar) SetMaxPendingMessages(v int) {
	pub.producerCfg.MaxPendingMessages = v
}

func (pub *Pulsar) SetDisableBatching(v bool) {
	pub.producerCfg.DisableBlockIfQueueFull = v
}

func (pub *Pulsar) SetBatchingMaxPublishDelay(v time.Duration) {
	pub.producerCfg.BatchingMaxPublishDelay = v
}

func (pub *Pulsar) SetBatchingMaxMessages(v uint) {
	pub.producerCfg.BatchingMaxMessages = v
}

func (pub *Pulsar) SetBatchingMaxSize(v uint) {
	pub.producerCfg.BatchingMaxSize = v
}

func (pub *Pulsar) SetBatcherBuilderType(v constant.BatcherBuilderType) {
	if v == constant.DefaultBatchBuilder {
		pub.producerCfg.BatcherBuilderType = pulsar.DefaultBatchBuilder
	} else {
		pub.producerCfg.BatcherBuilderType = pulsar.KeyBasedBatchBuilder
	}

}

func (pub *Pulsar) SetPublisherSchema(v string) {
	pub.producerCfg.Schema = pulsar.NewJSONSchema(v, nil)
}

func (pub *Pulsar) SetSendTimeout(v time.Duration) {
	pub.producerCfg.SendTimeout = v
}

func (pub *Pulsar) SetConnectionTimeout(v time.Duration) {
	pub.clientCfg.ConnectionTimeout = v
}

func (pub *Pulsar) SetOperationTimeout(v time.Duration) {
	pub.clientCfg.OperationTimeout = v
}

func (pub *Pulsar) SetKeepAliveInterval(v time.Duration) {
	pub.clientCfg.KeepAliveInterval = v
}

func (pub *Pulsar) SetMaxConnectionPerBrokers(v int) {
	pub.clientCfg.MaxConnectionsPerBroker = v
}

func (pub *Pulsar) SetCompressionType(v constant.CompressionType) {
	switch v {
	case constant.LZ4:
		pub.producerCfg.CompressionType = pulsar.LZ4
	case constant.ZLib:
		pub.producerCfg.CompressionType = pulsar.ZLib
	case constant.ZSTD:
		pub.producerCfg.CompressionType = pulsar.ZSTD
	default:
		pub.producerCfg.CompressionType = pulsar.NoCompression
	}

}

func (pub *Pulsar) SetCompressionLevel(v constant.CompressionLevel) {
	switch v {
	case constant.Faster:
		pub.producerCfg.CompressionLevel = pulsar.Faster
	case constant.Better:
		pub.producerCfg.CompressionLevel = pulsar.Better
	default:
		pub.producerCfg.CompressionLevel = pulsar.Default
	}
}

func (pub *Pulsar) SetHashScheme(v constant.HashingScheme) {
	if v == constant.JavaStringHash {
		pub.producerCfg.HashingScheme = pulsar.JavaStringHash
	} else {
		pub.producerCfg.HashingScheme = pulsar.Murmur3_32Hash
	}
}

func (pub *Pulsar) SetDisableMultiSchema(v bool) {
	pub.producerCfg.DisableMultiSchema = v
}

func (pub *Pulsar) SetIsOnlyPushUid(v bool) {
	pub.isOnlyPushUid = v
}

func (pub *Pulsar) GetPublisherSchema() interface{} {
	return pub.producerCfg.Schema
}

func (pub *Pulsar) setClientCfg(configMap map[string]string) *e.Error {
	var err error
	pub.clientCfg.URL = configMap["BROKERS"]
	if configMap["USERNAME"] != "" && configMap["PASSWORD"] != "" {
		pub.clientCfg.Authentication, err = pulsar.NewAuthenticationBasic(
			configMap["USER_NAME"],
			configMap["PASSWORD"],
		)
		if err != nil {
			return e.New(err.Error(), "PULSAR", "NewClientConfig")
		}
	}
	if configMap["TOKEN"] != "" {
		pub.clientCfg.Authentication = pulsar.NewAuthenticationToken(configMap["TOKEN"])
	}
	if strings.ToLower(configMap["USE_SSL"]) == "yes" || strings.ToLower(configMap["USE_SSL"]) == "true" {
		pub.clientCfg.Authentication = pulsar.NewAuthenticationTLS(configMap["SSL_CERT"], configMap["SSL_KEY"])
		if strings.ToLower(configMap["VERIFY_SSL"]) == "true" || strings.ToLower(configMap["VERIFY_SSL"]) == "yes" {
			pub.clientCfg.TLSAllowInsecureConnection = true
		}
		pub.clientCfg.TLSTrustCertsFilePath = configMap["SSL_CA"]
	}
	//set default timeout
	//pub.clientCfg.ConnectionTimeout =time.Second
	//pub.clientCfg.OperationTimeout = time.Second
	return nil
}

func (pub *Pulsar) setProducerCfg(configMap map[string]string) {
	pub.producerCfg.Topic = configMap["TOPIC"]
	//default
	pub.producerCfg.SendTimeout = 5 * time.Second
	if configMap["SEND_TIMEOUT"] != "" {
		sendTimeout := utils.ItoInt(configMap["SEND_TIMEOUT"])
		if sendTimeout > 0 {
			pub.producerCfg.SendTimeout = time.Duration(sendTimeout) * time.Second
		}
	}
	//pub.producerCfg.CompressionType=pulsar.LZ4
	//pub.producerCfg.CompressionLevel=
	//.Faster
}

func (pub *Pulsar) GetTopicName() string {
	return pub.topic
}

func errorHandler(configMap map[string]string, err string) *e.Error {
	if log.LogMode() != 0 {
		dataCfgStr, errParse := utils.MapToJSONString(configMap)
		if errParse != nil {
			return e.New(errParse.Error(), "PULSAR", "PUBLISHER")
		}
		return e.New(fmt.Sprintf("%s: %s", err, dataCfgStr), "PULSAR", "PUBLISHER")
	} else {
		return e.New(err, "PULSAR", "PUBLISHER")
	}
}
