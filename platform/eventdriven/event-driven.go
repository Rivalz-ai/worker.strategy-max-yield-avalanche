package eventdriven

import (
	"encoding/json"
	//"github.com/google/uuid"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/event"
	ev "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/event"
	r "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/cache/redis"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/config/vault"

	//"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/pubsub"
	srv_cfg "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"

	//"github.com/ThreeDotsLabs/watermill/message"
	//"time"
	"context"

	e "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/error"
	"go.elastic.co/apm/v2"
	//"fmt"
	//"sync"
)

// unit receive from BUS(kafka pubsub)
type EventDriven struct {
	id                      string
	publisher               pubsub.IPublisher
	subscriber              pubsub.ISubscriber
	redis                   *r.CacheHelper
	no_update_pushlish_time bool
}

//intial publisher
/*
-vault_config_path: [service|worker]/pub/pulsar
 1. single topic
 	[service|worker]/pub/pulsar
 2. multi-topic
    [service|worker]/pub/pulsar/general
    [service|worker]/pub/pulsar/<topic-name>

args[0]: map[string]interface{}
-publisher_name : uniqueue id of publisher: worker + hostname
-pub_schema: map[string]string schema of publisher, key of map = topic name in vault
-sub_schema: map[string]string schema of subscriber, key of map = topic name in vault
-pub_type: kafka | pulsar
*/
func (ev *EventDriven) InitialPublisher(vault *vault.Vault, vault_config_path string, service_id string, args ...interface{}) *e.Error {
	ev.id = service_id
	var err *e.Error
	ev.publisher, err = pubsub.NewPublisher(vault, vault_config_path, args...)
	if err != nil {
		return err
	}
	//
	return nil
}

//intial publisher by path
/*
-vault_config_path: [service|worker]/pub/pulsar
 1. single topic
 	[service|worker]/pub/pulsar
 2. multi-topic
    [service|worker]/pub/pulsar/general
    [service|worker]/pub/pulsar/<topic-name>

args[0]: map[string]interface{}
-publisher_name : uniqueue id of publisher: worker + hostname
-pub_schema: map[string]string schema of publisher, key of map = topic name in vault
-sub_schema: map[string]string schema of subscriber, key of map = topic name in vault
-sub_type: kafka | pulsar
*/
func (ev *EventDriven) InitialPublisherByPath(vault *vault.Vault, vault_config_path, event_path string, service_id string, args ...interface{}) *e.Error {
	ev.id = service_id
	var err *e.Error
	//
	index := -1
	var PubConfig *srv_cfg.PubConfig

	for i := 0; i < len(args); i++ {
		if utils.GetType(args[i]) == "PubConfig" {
			PubConfig = utils.ValuePTR(args[i]).(*srv_cfg.PubConfig)
			index = i
			break
		}
	}
	if index >= 0 {
		//if PubConfig.EventPath==""{
		PubConfig.EventPath = event_path
		args[index] = PubConfig
		//}
	} else {
		args = append(
			args,
			&srv_cfg.PubConfig{
				EventPath: event_path,
			},
		)
	}
	ev.publisher, err = pubsub.NewPublisher(vault, vault_config_path, args...)
	if err != nil {
		return err
	}
	//
	return nil
}

//initial subscriber
/*
-vault_config_path: [service|worker]/pub/pulsar
 1. single topic
 	[service|worker]/pub/pulsar
 2. multi-topic
    [service|worker]/pub/pulsar/general
    [service|worker]/pub/pulsar/<topic-name>
service id: unique worker name/service name
args[0]: map[string]interface{}
-sub_schema: map[string]string schema of subcriber, key of map = topic name on Vault
-log_item_general_success = event.LogItemSuccessFn
-log_item_success = event.LogItemSuccessFn
-sub_type: kafka | pulsar
*/
func (ev *EventDriven) InitialSubscriber(vault *vault.Vault, vault_config_path string, service_id string, callbackfn event.ConsumeFn, args ...interface{}) *e.Error {
	ev.id = service_id
	var err *e.Error
	ev.subscriber, err = pubsub.NewSubscriber(vault, vault_config_path, ev.id, callbackfn, args...)
	if err != nil {
		return err
	}
	//
	return nil
}

// Set call back function
func (ev *EventDriven) WithCallBackFn(fn event.ConsumeFn) {
	ev.subscriber.WithCallBackFn(fn)
}

func (ev *EventDriven) SetNoInject(v bool) {
	ev.subscriber.SetNoInject(v)
}

/*
repush item fail to topic
*/
func (ev *EventDriven) SetPublisherForSubscriber() {
	//ev.subscriber.SetPushlisher(ev.Publish)
}

// publish event to BUS
// args is list of string
// args[0] for message key
// args[1] apm context
func (ev *EventDriven) Publish(event ev.Event, args ...interface{}) *e.Error {
	//event.EventID = uuid.New()
	/*if !ev.no_update_pushlish_time {
		event.PushlishTime = time.Now()
	}
	event.ProcessedFlow = event.ProcessedFlow + "->" + ev.id
	if event.Transaction_start_time == 0 { //create new txn
		event.Transaction_id = uuid.New()
		event.Transaction_start_time = time.Now().Unix()
	}
	*/
	//check args[1] is apm context, then add trace context to event_header
	//?????? create apm txn here if empty or create new apm txn from parent in ctx, must create child apm txn and use trace context of it paste to publish, can not use parent trace context here
	//serialize event
	key := ""
	var ctx context.Context
	for _, v := range args {
		if utils.GetType(v) == "string" {
			key = utils.ItoString(v)
		} else if utils.GetType(v) == "valueCtx" {
			ctxTmp, ok := v.(context.Context)
			if ok {
				ctx = ctxTmp
			}
		}
	}
	if ctx != nil { //has context
		header_i := event.EventHeader
		header := utils.Dictionary()
		if header_i != nil {
			var err error
			header, err = utils.ItoDictionary(header_i)
			if err != nil {
				log.Error(err.Error(), "Convert_EventHeader")
			}
		}

		txn := apm.TransactionFromContext(ctx)
		if txn != nil {
			traceContext := txn.TraceContext()
			header["apm_trace_context"] = traceContext
			event.EventHeader = header
		}
	}
	data, err := json.Marshal(event)
	if err != nil {
		//log.Error(err.Error(),"EVENT_DRIVEN_SERIALIZE")
		return e.New(err.Error(), "PUBLISH_MARSHAL_EVENT")
	}
	return ev.publisher.Publish(data, key)
}
func (ev *EventDriven) PublishAsync(event ev.Event, errorCh chan<- *e.Error, successChan chan<- string, args ...string) {
	//serialize event
	data, err := json.Marshal(event)
	if err != nil {
		errorCh <- e.New(err.Error(), "")
		return
	}
	if len(args) > 0 {
		ev.publisher.PublishAsync(data, errorCh, successChan, args[0])
	} else {
		ev.publisher.PublishAsync(data, errorCh, successChan, "")
	}
}

// get event from BUS
func (ev *EventDriven) Subscribe() *e.Error {
	err := ev.subscriber.Consume()
	if err != nil {
		return err
	}
	return nil
}
func (ev *EventDriven) Clean() {
	//if ev.subscriber!=nil{
	ev.subscriber.Clean()
	//}
}
func (ev *EventDriven) SetNoUpdatePublishTime(v bool) {
	ev.no_update_pushlish_time = v
}

/*
Process Event Template
func ProcessFn(messages <-chan *message.Message) {
	for msg := range messages {
		log.Printf("received message: %s, payload: %s", msg.UUID, string(msg.Payload))

		// we need to Acknowledge that we received and processed the message,
		// otherwise, it will be resent over and over again.
		msg.Ack()
	}
}
*/
