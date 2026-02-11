package pulsar

import (
	"os"
	"strings"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/pubsub/constant"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"

	"fmt"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/apm/apmelk"
	e "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/error"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/event"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/config/vault"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	vault_cfg "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/pubsub/config"
	srv_cfg "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service"
	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/google/uuid"
)

type Subscriber struct {
	//uniqueue id of subscriber, it will be worker_name+hostname
	id string
	//subscriber           pulsar.Consumer
	//topic where consumer will consume message: if multi topic then use "," for separate
	topic string
	//callback func for process message
	ProcessFn event.ConsumeFn
	//callback func for publisher push sucess item to success topic
	log_item_general_success_fn event.LogItemSuccessFn
	log_item_success_fn         event.LogItemSuccessFn
	//number of consumer per pod, 2pod wil be 2xnum_consumer, each consumer is a goroutine
	num_consumer int
	mu           sync.Mutex
	//schedule count current number of consumer
	current_num_consumer int
	//inject consume_time, finish_time to message or not, default: wil inject
	no_inject bool
	//if item fail, will push item to Retry letter topic or not, default: will retry
	no_use_retry bool
	// if no_use_retry=true, how long fail item was process again(second)
	retry_delay int64 //default 60s
	//
	configMap map[string]string
	//option of go-pulsar client
	clientCfg pulsar.ClientOptions
	//
	consumerCfg pulsar.ConsumerOptions
	//after process item, if success log item to general topic sucess, default false
	log_item_general_success bool
	//after process item, if success log item to  topic sucess, ex: topic name is: abc, then item will store in abc_success
	log_item_success bool
	//
	log_item_fail bool
	//mark local variable
	is_local bool
	//
	dynamic_subscription_name bool
	//
	consume_type string //defaut latest
	//
	service_name string
	//
	apm_txn_name string
	apm_txn      *apmelk.APMTransaction
}

// Initial Subscriber
/*
vault_service_path_config: path of worker/service
worker_name: unique worker name
args[0]: map[string]interface{}
-sub_schema: map[string]string schema of subcriber, key of map = topic name on Vault
-log_item_general_success_fn = event.LogItemSuccessFn
-log_item_success_fn = event.LogItemSuccessFn
*/
func (sub *Subscriber) Initial(vault *vault.Vault, vault_path_config string, worker_name string, callbackfn event.ConsumeFn, args ...interface{}) *e.Error {
	log.Info("Initialing Pulsar subscriber...", "PULSAR")
	// if vault_path_config == "" {
	// 	return e.New("Vault config path for Pulsar is empty", "SUBSCRIBER")
	// }
	//
	hostname, err_h := os.Hostname()
	if err_h != nil {
		log.Warn(fmt.Sprintf("Error get Hostname: %s", err_h.Error()), "SUBSCRIBER")
	}
	//prd, stg, dev default to send to retry queue if item fail
	//local Env resend message
	if os.Getenv("ENV") == "local" {
		sub.SetNoUseRetry(true)
		sub.is_local = true
	}
	sub.id = worker_name + "_" + hostname
	sub.service_name = worker_name
	sub.apm_txn_name = worker_name
	//global event bus config path
	var localConfigMap, configMap map[string]string
	globalConfigMap := vault_cfg.GetConfig(vault, "pubsub/sub/pulsar/general")
	if vault_path_config != "" {
		localConfigMap = vault_cfg.GetConfig(vault, vault_path_config)
		configMap = vault_cfg.MergeConfig(globalConfigMap, localConfigMap)
	} else {
		configMap = globalConfigMap
	}

	//read local config from args
	cfg := srv_cfg.ArgsToMapConfig(args)
	if cfg != nil {
		if val, ok := cfg["sub_schema"]; ok && val != nil {
			// set Schema
			schemaMap, err := utils.ItoDictionaryS(cfg["sub_schema"])
			if err != nil {
				//single schema
				schema := utils.ItoString(cfg["sub_schema"])
				if schema == "" {
					log.Warn(err.Error(), "CONVERT_INTERFACE_STRING")
				} else {
					sub.SetConsumerSchema(schema)
				}
			} else {
				if schema, ok := schemaMap[configMap["TOPIC"]]; ok {
					sub.SetConsumerSchema(schema)
				}
			}
		}
		if val, ok := cfg["log_item_general_success_fn"]; ok && val != nil {
			sub.log_item_general_success_fn = val.(event.LogItemSuccessFn)
		}
		if val, ok := cfg["log_item_success_fn"]; ok && val != nil {
			sub.log_item_success_fn = val.(event.LogItemSuccessFn)
		}
		if val, ok := cfg["consumer_group"]; ok && len(val.(string)) > 0 {
			configMap["CONSUMER_GROUP"] = val.(string)
		}
		/*
			if val, ok := cfg["consumer_type"]; ok && len(val.(string)) > 0 {
				configMap["CONSUMER_TYPE"] = val.(string)
			}
		*/
		if val, ok := cfg["topic"]; ok && len(val.(string)) > 0 {
			configMap["TOPIC"] = val.(string)
		}
		if val, ok := cfg["num_consumer"]; ok && len(val.(string)) > 0 {
			configMap["NUM_CONSUMER"] = val.(string)
		}
		if val, ok := cfg["retry_letter_topic"]; ok && len(val.(string)) > 0 {
			configMap["RETRY_LETTER_TOPIC"] = val.(string)
		}
		//retry enable
		if configMap["NO_RETRY"] == "true" {
			sub.SetNoUseRetry(true)
		} else if configMap["NO_RETRY"] == "false" {
			sub.SetNoUseRetry(false)
		}
		if val, ok := cfg["no_use_retry"]; ok && val.(bool) {
			sub.SetNoUseRetry(val.(bool))
		}
		//retry interval => second
		if configMap["RETRY_INTERVAL"] != "" {
			retry_interval := utils.ItoInt64(configMap["RETRY_INTERVAL"])
			if retry_interval > 0 {
				sub.retry_delay = retry_interval
			}
		}
		if val, ok := cfg["RETRY_INTERVAL"]; ok {
			sub.retry_delay = val.(int64)
		}
		if val, ok := cfg["APM_TXN_NAME"]; ok && len(val.(string)) > 0 {
			sub.apm_txn_name = val.(string)
		}
	}

	if !vault_cfg.ValidateConsumerInfo(configMap) {
		return e.New("Configs for consumers were wrong. Please check again !!!", "VALID_CONSUMER_CONFIG", configMap)
	}

	sub.setClientCfg(configMap)
	sub.setSubscriberConfig(configMap)

	//set default schema if user do not pass schema
	if sub.consumerCfg.Schema == nil {
		sub.SetConsumerSchema(EventSchema)
	}
	//default  how long will consume retry letter topic, second
	if sub.retry_delay <= 0 {
		sub.retry_delay = 60 //60 seconds
	}
	// For default we will turn on retry and set default for retry, dead letter topic with max retry is 7
	// Set general dead letter queue with name persistent://{tenant}/{namespace}/log_item_failed
	// Set retry letter queue with name persistent://{tenant}/{namespace}/{topic}_retry
	if !sub.no_use_retry {
		var pubInfo []string
		var nameSpaceInfo string
		var topicInfos []string
		infos := strings.Split(configMap["TOPIC"], ",")
		for _, info := range infos {
			pubInfo = strings.Split(info, "/")
			nameSpaceInfo = strings.Join(pubInfo[2:len(pubInfo)-1], "/")
			topicInfos = append(topicInfos, pubInfo[len(pubInfo)-1])
		}
		sub.SetRetryEnable(true)
		//set retry letter topic
		retry_topic := configMap["RETRY_LETTER_TOPIC"]
		if retry_topic == "" {
			retry_topic = fmt.Sprintf("persistent://%s/%s_retry", nameSpaceInfo, strings.Join(topicInfos, "_"))
		}
		retry_time := uint32(5)
		if configMap["NUM_RETRY"] != "" {
			i_retry_time := utils.ItoInt(configMap["NUM_RETRY"])
			retry_time = uint32(i_retry_time)
			if retry_time <= 0 {
				retry_time = uint32(5)
			}
		}
		//
		sub.SetDQLConfig(
			retry_topic,
			fmt.Sprintf(configMap["DEAD_LETTER_TOPIC"]), retry_time)
	} else {
		sub.SetRetryEnable(false)
	}

	if cfg != nil && cfg["consumer_type"] != nil {
		sub.SetSubscriptionType(cfg["consumer_type"].(constant.ConsumerType))
	} else {
		sub.SetSubscriptionType(constant.Shared)
	}
	//
	if cfg != nil && cfg["consumer_position"] != nil && sub.consume_type == "" { //not set by code, set by code higher priority
		sub.consume_type = strings.ToLower(utils.ItoString(cfg["consumer_position"]))
	}
	//set default if not set
	if sub.consume_type == "" {
		sub.consume_type = "latest"
	}
	sub.configMap = configMap

	topic := configMap["TOPIC"]
	sub.num_consumer = utils.ItoInt(configMap["NUM_CONSUMER"])
	sub.topic = topic
	sub.ProcessFn = callbackfn

	//try a new client for check config ok or not, consumers will create when excute consume method
	client, err := pulsar.NewClient(sub.clientCfg)
	if err != nil {
		return e.NewErr(err, "CONNECT_PULSAR", sub.configMap)
	}

	subscriber, err := client.Subscribe(sub.consumerCfg)
	if err != nil {
		return e.NewErr(err, "SUBSCRIBE_PULSAR", sub.configMap)
	}
	//
	defer subscriber.Close()
	defer client.Close()
	//
	log.Info(fmt.Sprintf("%s %s: %s", "-Pulsar consumer brokers: ", sub.configMap["BROKERS"]+" | "+sub.topic, " connected"), "CONSUMER")
	return nil
}

// Set call back function
func (sub *Subscriber) WithCallBackFn(fn event.ConsumeFn) {
	sub.ProcessFn = fn
}

// consume message
func (sub *Subscriber) Consume() *e.Error {
	log.Info(fmt.Sprintf("Number of cosumer: %s", utils.ItoString(sub.num_consumer)))
	subList := []pulsar.Consumer{}
	// ctx, cancelFunc := context.WithCancel(context.Background())
	// wg := &sync.WaitGroup{}
	for i := 0; i < sub.num_consumer; i++ {
		// wg.Add(1)
		client, err := pulsar.NewClient(sub.clientCfg)
		if err != nil {
			return e.NewErr(err, "CONSUMER_NEW_CLIENT")
		}
		subscriber, err := client.Subscribe(sub.consumerCfg)
		subList = append(subList, subscriber)
		if err != nil {
			return e.NewErr(err, "CONSUMER_SUBSCRIBE")
		}
		sub.current_num_consumer += 1
		messages := subscriber.Chan()
		go sub.ProcessMesasge(i+1, messages)
	}
	/*
		go func() {
			for {
				time.Sleep(300 * time.Second)
				fmt.Println("===>CURRENT_NUM_WORKER: ", sub.current_num_consumer)
			}
		}()
	*/
	//
	c := make(chan os.Signal)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)
	<-c
	close(c)
	log.Info("*********************************\nShutdown signal received\n*********************************")
	// cancelFunc() // Signal cancellation to context.Context
	// wg.Wait()    // Block here until are workers are done
	if strings.Contains(sub.GetSubscriptionName(), "websocket") {
		for _, subscribe := range subList {
			err := subscribe.Unsubscribe() //gracefull shutdown, wait all subcriber done task.
			if err != nil {                // error because there still consumer in consumer group
				subscribe.Close()
			}
		}
	} else {
		for _, subscribe := range subList {
			subscribe.Close() //gracefull shutdown, wait all subcriber done task.
		}
	}

	log.Info("Consumer stoped", "Consumer")
	return nil
}

func (sub *Subscriber) ProcessMesasge(i int, cms <-chan pulsar.ConsumerMessage) {
	defer func() {
		// wg.Done()
		sub.mu.Lock()
		if sub.current_num_consumer > 0 {
			sub.current_num_consumer -= 1
		}
		sub.mu.Unlock()
	}()
	log.Info(fmt.Sprintf("Consumer: %s-[%s] started", sub.id, utils.ItoString(i)))

	for cm := range cms {
		consumer := cm.Consumer
		msg := cm.Message
		event, err := sub.ExtractEvent(msg)
		if err != nil {
			log.Error(err.Msg(), "ProcessMesasgeExtractEvent", event)
			continue
		}
		//apm txn create
		apm_txn, ctx, err2 := GenerateAPMTxnContext(event, sub.apm_txn_name)
		if err2 != nil {
			log.Error(err2.Error(), "ProcessMesasgeAPMTxn", event)
			continue
		}
		sub.apm_txn = apm_txn
		//
		properties := msg.Properties()
		old_log := ""
		if properties != nil {
			if val, ok := properties["log"]; ok {
				old_log = val
				ev_header, err := utils.ItoDictionary(event.EventHeader)
				if err == nil {
					ev_header["log"] = val
					event.EventHeader = ev_header
				}
			}
		}
		/*if !sub.no_inject {
			InjectComsumeTime(&event)
		}*/
		//event.ProcessedFlow = event.ProcessedFlow + "->" + sub.id
		//event.WorkerID = i
		is_consumed_log := true
		//event.Uid=utils.ItoString(i)
		err_p := sub.ProcessFn(event, ctx) // => callback Fn
		if err_p != nil {
			is_consumed_log = false
			log.Error(err_p.Error(), "ProcessMesasge", event)
			//push message to retry topic
			//default rule
			if !sub.no_use_retry && !sub.is_local { //server ENV, and set no_use_retry=false, send message to Retry Letter Topic for reconsume latter
				log_retry := utils.DictionaryString()
				log_retry["log"] = old_log + " | " + err_p.Error()
				consumer.ReconsumeLaterWithCustomProperties(msg, log_retry, time.Duration(sub.retry_delay)*time.Second)
				//consumer.ReconsumeLater(msg,time.Duration(sub.retry_delay)*time.Second)
			} else if !sub.is_local { //server ENV,and set no_use_retry=true => ACK, and do not send to Retry Letter Topic
				consumer.Ack(msg)
			} else { //local ENV, send Non ACK => pulsar resend again message forever(because pulsar think message was loss)
				consumer.Nack(msg)
			}
		} else {
			consumer.Ack(msg)
		}
		//end apm txn
		if sub.apm_txn != nil {
			sub.apm_txn.End()
		}
		/*if !sub.no_inject {
			InjectFinishTime(&event)
		}*/
		//log item success to general topic success
		if is_consumed_log && sub.log_item_general_success_fn != nil && sub.log_item_general_success {
			err := sub.log_item_general_success_fn(event)
			if err != nil {
				log.Error(err.Error(), "ProcessMesasge")
			}
		}
		//log item success to topic success of queue
		if is_consumed_log && sub.log_item_success_fn != nil && !sub.log_item_success {
			err := sub.log_item_success_fn(event)
			if err != nil {
				log.Error(err.Error(), "ProcessMesasge")
			}
		}
	}
}

func (sub *Subscriber) GetTopicName() string {
	return sub.topic
}

/*
	func InjectComsumeTime(event *event.Event) {
		event.ConsumeTime = time.Now()
	}

	func InjectWorkerName(event *event.Event, worker_name string) {
		event.ProcessedFlow = event.ProcessedFlow + "->" + worker_name
	}

	func InjectFinishTime(event *event.Event) {
		if event != nil {
			event.FinishTime = time.Now()
			event.ProcessingTime = time.Since(event.ConsumeTime).Seconds()
		}
	}
*/
func (sub *Subscriber) SetSubscriptionName(v string) {
	sub.consumerCfg.SubscriptionName = v
}
func (sub *Subscriber) GetSubscriptionName() string {
	return sub.consumerCfg.SubscriptionName
}
func (sub *Subscriber) SetNoInject(no_inject bool) {
	sub.no_inject = no_inject
}
func (sub *Subscriber) SetLogGeneralSuccess(v bool) {
	sub.log_item_general_success = v
}
func (sub *Subscriber) SetLogSuccess(v bool) {
	sub.log_item_success = v
}
func (sub *Subscriber) SetRetryTime(v int) { //second
	sub.retry_delay = int64(v)
}
func (sub *Subscriber) SetLogFail(v bool) {
	sub.log_item_fail = v
}

/*
	func (sub *Subscriber) SetNoCache(no_cache bool) {
		sub.no_cache = no_cache
	}
*/
func (sub *Subscriber) SetSubscriptionType(v constant.ConsumerType) {
	switch v {
	case constant.Exclusive:
		sub.consumerCfg.Type = pulsar.Exclusive
	case constant.KeyShared:
		sub.consumerCfg.Type = pulsar.KeyShared
		sub.consumerCfg.KeySharedPolicy = &pulsar.KeySharedPolicy{
			//Mode: pulsar.KeySharedPolicyModeAutoSplit,
			AllowOutOfOrderDelivery: true,
		}
	case constant.Failover:
	default:
		sub.consumerCfg.Type = pulsar.Shared
	}
}

// latest || earlier
func (sub *Subscriber) SetSubscriptionInitialPosition(v string) {
	sub.consume_type = v
}
func (sub *Subscriber) SetReceiverQueueSize(v int) {
	sub.consumerCfg.ReceiverQueueSize = v
}
func (sub *Subscriber) SetConsumerSchema(v string) {
	sub.consumerCfg.Schema = pulsar.NewJSONSchema(v, nil)
}
func (sub *Subscriber) GetConsumerSchema() interface{} {
	return sub.consumerCfg.Schema
}
func (sub *Subscriber) SetDQLConfig(retryLetterTopic, deadLetterTopic string, maxDeliveries uint32) {
	sub.consumerCfg.DLQ = &pulsar.DLQPolicy{
		RetryLetterTopic: retryLetterTopic,
		DeadLetterTopic:  deadLetterTopic,
		MaxDeliveries:    maxDeliveries,
	}
}
func (sub *Subscriber) SetAckWithResponse(v bool) {
	sub.consumerCfg.AckWithResponse = v
}

func (sub *Subscriber) SetNoUseRetry(v bool) {
	sub.no_use_retry = v
}
func (sub *Subscriber) ExtractEvent(messages pulsar.Message) (event.Event, *e.Error) {
	event := event.Event{}
	messages.GetSchemaValue(&event)
	event_header := utils.Dictionary()
	if event.EventHeader != nil {
		header, _ := utils.ItoDictionary(event.EventHeader)
		event_header = header
	}
	event_header["publish_time"] = messages.PublishTime()
	event.EventHeader = event_header
	return event, nil
}
func (sub *Subscriber) GetRetryEnable() bool {
	return sub.consumerCfg.RetryEnable
}
func (sub *Subscriber) SetDynamicSubscriptionName(v bool) {
	sub.dynamic_subscription_name = v
}
func (sub *Subscriber) SetRetryEnable(v bool) {
	sub.consumerCfg.RetryEnable = v
}
func (sub *Subscriber) SetTopicName(v string) {
	sub.consumerCfg.Topic = v
}
func (sub *Subscriber) SetTopicNames(v []string) {
	sub.consumerCfg.Topics = v
}

func (sub *Subscriber) Clean() {
	//sub.subscriber.Close()
}

func (sub *Subscriber) setClientCfg(configMap map[string]string) *e.Error {
	var err error
	sub.clientCfg.URL = configMap["BROKERS"]
	if configMap["USERNAME"] != "" && configMap["PASSWORD"] != "" {
		sub.clientCfg.Authentication, err = pulsar.NewAuthenticationBasic(
			configMap["USER_NAME"],
			configMap["PASSWORD"],
		)
		if err != nil {
			return e.New(err.Error(), "NewClientConfig")
		}
	}
	if configMap["TOKEN"] != "" {
		sub.clientCfg.Authentication = pulsar.NewAuthenticationToken(configMap["TOKEN"])
	}
	if strings.ToLower(configMap["USE_SSL"]) == "yes" || strings.ToLower(configMap["USE_SSL"]) == "true" {
		sub.clientCfg.Authentication = pulsar.NewAuthenticationTLS(configMap["SSL_CERT"], configMap["SSL_KEY"])
		if strings.ToLower(configMap["VERIFY_SSL"]) == "true" || strings.ToLower(configMap["VERIFY_SSL"]) == "yes" {
			sub.clientCfg.TLSAllowInsecureConnection = true
		}
		sub.clientCfg.TLSTrustCertsFilePath = configMap["SSL_CA"]
	}
	return nil
}

func (sub *Subscriber) setSubscriberConfig(configMap map[string]string) {
	topics := strings.Split(configMap["TOPIC"], ",")
	if len(topics) == 1 {
		sub.consumerCfg.Topic = configMap["TOPIC"]
	} else {
		sub.consumerCfg.Topics = topics
	}
	sub.consumerCfg.Name = "Treehouse-SDK-1.0-Consumer" + "-" + uuid.New().String()
	sub.consumerCfg.SubscriptionName = configMap["CONSUMER_GROUP"]
	if configMap["ALWAYS_LAST_CONSUME"] != "" {
		if configMap["ALWAYS_LAST_CONSUME"] == "true" || configMap["ALWAYS_LAST_CONSUME"] == "1" {
			sub.dynamic_subscription_name = true
		}
	}
	if sub.dynamic_subscription_name {
		hostname, _ := os.Hostname()
		sub.consumerCfg.SubscriptionName += "-" + hostname
	}
	sub.consumerCfg.ReceiverQueueSize = 10
	//sub.consumerCfg.SubscriptionInitialPosition = pulsar.SubscriptionPositionEarliest
	// latest for new subscription group join, if this subscription name restart, still consume earlier message not consume yet when it was restart;
	//if want always latest must dynamic subscription name
	if sub.consume_type == "" || sub.consume_type == "latest" {
		sub.consumerCfg.SubscriptionInitialPosition = pulsar.SubscriptionPositionLatest
	} else {
		sub.consumerCfg.SubscriptionInitialPosition = pulsar.SubscriptionPositionEarliest
	}

}
