package worker

import (
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/apm/apmelk"
	//"github.com/google/uuid"
	e "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/error"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/event"
	ev "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/event"
	base "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/func"
	r "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/cache/redis"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/config/vault"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db/mongo"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/elasticsearch"
	ed "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/eventdriven"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	vault_cfg "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/pubsub/config"
	srv_cfg "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service"
	grpc_client "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service/micro/grpc/client"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"

	//"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db/mongo/status"
	//e "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/error"
	//"os"
	//"github.com/joho/godotenv"
	"fmt"
	//"errors"
	//"time"
)

type Worker struct {
	//worker name
	worker_name string
	//key-value store management
	Config *vault.Vault
	//global apm server
	apm_agent apmelk.APMAgent
	//event driven
	Pub map[string]*ed.EventDriven
	//
	Sub ed.EventDriven
	//db map[string]dbconnection
	Mgo db.MongoDB
	//influxdb
	Influx db.InfluxDB
	//Redis
	Redis r.CacheHelper
	//Redis WS Event store
	RedisEvent r.CacheHelper
	//log item genral success publisher
	log_item_general_success_pub ed.EventDriven
	//log publisher
	log_item_success_pub ed.EventDriven
	//log
	//micro client
	Client map[string]*grpc_client.GenericGRPCClient
	//default is log item to general_success
	log_item_general_success bool
	//default is No log item success
	log_item_success bool
	//args
	args interface{}
	//enable redis, default no init
	enable_redis bool
	//enable redit websocket event default no
	enable_redis_ws_event bool
	//ElasticSearch
	Es elasticsearch.ElasticSearch
	//PostgresDB
	Pg db.PgDB
	//enable ElasticSearch
	enable_es bool
	//enable PostgresDB
	enable_pg bool
}

//initial n worker
/*
configPath: path of worker/service
args[0]: map[string]interface{}
-pub_schema: map[string]string schema of subcriber, key of map is topic name on vault
-sub_schema: map[string]string schema of subcriber, key of map is topic name on vault
-model=map[string]interface{} => mongo db
-model_influx = map[string]interface{} => influx db
-redis: true
-redis_ws_event: true
-apm = true =>enable APM server
-pub_type: kafka | pulsar
-sub_type: kafka | pulsar
*/
func (w *Worker) Initial(worker_name string, callbackfn event.ConsumeFn, args ...interface{}) {
	//get ENV
	base.LoadENV()
	//
	log.Initial(worker_name)
	w.worker_name = worker_name
	//initial Server configuration
	var config vault.Vault
	w.Config = &config
	w.Config.Initial(fmt.Sprintf("%s/%s", "worker", worker_name))
	//
	//ReInitial Destination for Logger?????
	if log.LogMode() != 2 { // not in local, locall just output log to std
		log_dest := w.Config.ReadVAR("logger/general/LOG_DEST")
		if log_dest == "kafka" {
			config_map := vault_cfg.GetConfig(w.Config, "logger/kafka")
			log.SetDestKafka(config_map)
		}
	}
	//load config
	cfg := srv_cfg.ArgsToMapConfig(args)

	/*var args map[string]interface{}
	var err error

	if argsConfig != nil {
		args, err = argsConfig.ConvertToMap()
		if err != nil {
			log.Info("-Fail to convert worker config")
			panic(err)
		}
	}
	*/
	//init apm cleint, in apm client will get global vault config ENABLE ,  service config ap/ENABLE_APM
	w.apm_agent.Initial(w.Config)

	//initial Event subscriber
	var err_s *e.Error
	pubType := vault_cfg.GetPubSubType(w.Config)
	subType := vault_cfg.GetPubSubType(w.Config)
	for i := 0; i < len(args); i++ {
		if utils.GetType(args[i]) == "PubConfig" {
			PubConfig := utils.ValuePTR(args[i]).(*srv_cfg.PubConfig)
			if PubConfig.PubType != "" {
				pubType = PubConfig.PubType
			}
		} else if utils.GetType(args[i]) == "SubConfig" {
			SubConfig := utils.ValuePTR(args[i]).(*srv_cfg.SubConfig)
			if SubConfig.SubType != "" {
				subType = SubConfig.SubType
			}
		}
	}
	//default alway init subscriber_log for push item consumer process success to log_item_sucess
	log.Info("1. Initialing Subscriber")
	subscriber_config_path := fmt.Sprintf("%s/%s/%s", "worker", worker_name, "sub/"+subType)
	if !w.log_item_general_success { // not default case
		log.Info("-Log for item success is disable")
	} else { //default case
		index, arg := srv_cfg.GetArgByType(args, "SubConfig")
		if arg != nil {
			var newArgs []interface{}
			newArgs = append(args[:index], args[index+1:]...)
			subConfig := arg.(*srv_cfg.SubConfig)
			subConfig.LogItemGeneralSuccessFn = w.LogItemGeneralSuccess
			newArgs = append(newArgs, subConfig)
			args = newArgs
		} else {
			args = append(
				args,
				&srv_cfg.SubConfig{
					LogItemGeneralSuccessFn: w.LogItemGeneralSuccess,
				},
			)
		}
		log.Info("-Log for item success is enable")
	}
	err_s = w.Sub.InitialSubscriber(
		w.Config, subscriber_config_path,
		worker_name,
		callbackfn,
		args...,
	)
	if err_s != nil {
		log.ErrorF(err_s.Msg(), err_s.Key(), subscriber_config_path)
	} else {
		log.Info("=>Init Subscriber was success")
	}
	//initial publisher
	log.Info("2. Initialing Publisher")
	/*err_p:=w.Ed.InitialPublisher(w.Config,fmt.Sprintf("%s/%s","workers",worker_name))
	if err_p!=nil{
		log.ErrorF(err_p.Msg(),err_p.Key())
	}*/
	//find publisher list
	service_path := fmt.Sprintf("%s/%s", "worker", worker_name)
	check, err_p := w.Config.CheckPathExist(service_path + "/pub/" + pubType)
	if err_p != nil {
		log.ErrorF(err_p.Msg(), "CHECK_PATH_SERVICE")
	}
	w.Pub = make(map[string]*ed.EventDriven)
	if check { //custom publisher, list topic
		config_path := service_path + "/pub/" + pubType
		topic_list := w.Config.ListItemByPath(service_path + "/pub/" + pubType)
		for _, topic := range topic_list {
			if !Map_PublisherContains(w.Pub, topic) && topic != "general" {
				original_topic := topic
				if len(topic_list) == 1 { //set default publish[main]
					topic = "main"
				}
				w.Pub[topic] = &ed.EventDriven{}
				//micro.Pub[event].SetNoUpdatePublishTime(true)
				err := w.Pub[topic].InitialPublisherByPath(w.Config, config_path, original_topic, w.worker_name, args...)
				if err != nil {
					log.ErrorF(err.Msg(), "INIT_PUBLISHER")
				}
				if len(topic_list) == 1 { //set pub[topic]=pub[main] in case dev want to direct push data without using PulishEvent method
					w.Pub[original_topic] = w.Pub[topic]
				}
			}
		}
	} else { //single topic
		path := service_path + "/pub/" + pubType
		_, err := w.Config.CheckItemExist(path)
		if err != nil {
			log.ErrorF(err.Msg(), "CHECK_PUB_PATH")
		}
		w.Pub["main"] = &ed.EventDriven{}
		err_p := w.Pub["main"].InitialPublisher(w.Config, path, w.worker_name, args...)
		if err_p != nil {
			log.ErrorF(err_p.Msg(), "INIT_PUBLISHER")
		}
	}
	log.Info("=>Init Publisher was success")
	if cfg != nil {
		if cfg["redis"] != nil {
			if utils.ItoBoolDefault(cfg["redis"]) {
				w.enable_redis = true
			}
		}
		if cfg["redis_ws_event"] != nil {
			if utils.ItoBoolDefault(cfg["redis_ws_event"]) {
				w.enable_redis_ws_event = true
			}
		}
		if cfg["elasticsearch"] != nil {
			if utils.ItoBoolDefault(cfg["elasticsearch"]) {
				w.enable_es = true
			}
		}
		if cfg["postgres"] != nil {
			if utils.ItoBoolDefault(cfg["postgres"]) {
				w.enable_pg = true
			}
		}
		//initial DB args[0] => mongodb
		if cfg["model"] != nil {
			models, err := utils.ItoDictionary(cfg["model"])
			if err != nil {
				log.ErrorF(err.Error(), "INITIAL_CONVERTION_MODEL")
			} else {
				err_init := w.Mgo.Initial(w.Config, models)
				if err_init != nil {
					log.Warn(err_init.Msg(), err_init.Key())
					panic("Can not found MongoDB config on VAULT: " + err_init.Key() + ":" + err_init.Msg())
				}
			}
		}
		//influxDB
		if cfg["model_influx"] != nil {
			models, err := utils.ItoDictionary(cfg["model_influx"])
			if err != nil {
				log.ErrorF(err.Error(), "INITIAL_CONVERTION_MODEL")
			} else {
				err_init := w.Influx.Initial(w.Config, models)
				if err_init != nil {
					log.Warn(err_init.Msg(), err_init.Key())
					panic("Can not found InfluxDB config on VAULT: " + err_init.Key() + ":" + err_init.Msg())
				}
			}
		}
		//init redis
		if w.enable_redis {
			redis, err_r := r.NewCacheHelper(w.Config, service_path+"/redis")
			if err_r != nil {
				log.Error(err_r.Msg(), "INIT_REDIS")
			}
			w.Redis = redis
		}
		//init redis event websocket
		if w.enable_redis_ws_event {
			redis_event, err_r := r.NewCacheHelper(w.Config, "cache/redis_ws_event")
			if err_r != nil {
				log.Error(err_r.Msg(), "INIT_REDIS")
			}
			w.RedisEvent = redis_event
		}
		//Generic Micro Client Init
		if cfg["generic_micro_client"] != nil {
			generic_remote_services, err := utils.ItoDictionaryS(cfg["generic_micro_client"])
			if err != nil {
				log.ErrorF(err.Error(), "INITIAL_CONVERTION_MODEL")
			} else {
				w.InitialGenericGRPCClient(generic_remote_services, false)
			}
		}
		//init elasticsearch
		if w.enable_es {
			err := w.Es.Initial(w.Config)
			if err != nil {
				log.Error(err.Msg(), "INIT_ELASTICH_SEARCH")
			}
		}
		//init Postgres
		if w.enable_pg {
			err := w.Pg.Initial(w.Config, srv_cfg.GetPgConfig(args))
			if err != nil {
				log.Error(err.Msg(), "INIT_POSTGRES")
			}
		}
	}
	//log item general success when subscribe topic, default is log
	if w.log_item_general_success {
		w.InitGeneralLogItemSuccessPub(args)
	}
	//log item success when subscribe topic, default is No log
	/*if w.log_item_success_pub{
		w.InitLogItemSuccessPub(args...)
	}*/

}

// Set call back function
func (w *Worker) WithCallBackFn(fn event.ConsumeFn) *Worker {
	w.Sub.WithCallBackFn(fn)
	return w
}

func (w *Worker) InitGeneralLogItemSuccessPub(args ...interface{}) {
	//initial publisher for streaming consumed Item to DB for easy tracking
	w.log_item_general_success_pub.SetNoUpdatePublishTime(true)
	path := "pubsub/sub/pulsar/log_item_success"
	err := w.log_item_general_success_pub.InitialPublisher(w.Config, path, w.worker_name, args...)
	if err != nil {
		log.ErrorF(err.Msg(), "InitGeneralLogItemSuccess")
	}
	//
}

/*
func (w *Worker) InitLogItemSuccessPub(args...interface{}) {
	//initial publisher for streaming consumed Item to DB for easy tracking
	w.log_item_general_success_pub.SetNoUpdatePublishTime(true)
	path:="pubsub/sub/pulsar/log_item_success"
	pubType:=cfg.GetpubType(vault)
	path:= fmt.Sprintf("%s/%s/%s/%s","workers",w.worker_name,log_item_success,pubType)
	check, err_p := w.Config.CheckPathExist(service_path + "/pub/"+pubType)

	err:=w.log_item_success_pub.InitialPublisher(w.Config,path,w.worker_name,"Consummer Logger")
	if err!=nil{
		log.ErrorF(err.Msg(),"InitGeneralLogItemSuccess")
	}
	//
}
*/
//not need to call if want to use SubscriberLog
// SubscriberLog => for push item success to log_item_success, for log_item_fail push from router
func (w *Worker) SetInitLogItemGeneralSuccess(v bool) {
	w.log_item_general_success = v
}

// start consumers
func (w *Worker) Start() {
	err := w.Sub.Subscribe()
	if err != nil {
		log.ErrorF(err.Msg(), err.Key())
	}
}
func (w *Worker) PushEvent(ev event.Event, args ...interface{}) *e.Error {
	event := event.Event{
		//EventID:      uuid.New(),
		EventName:   ev.EventName,
		EventData:   ev.EventData,
		Uid:         ev.Uid,
		EventHeader: ev.EventHeader,
		//SourceID:     w.worker_name,
		//Flow:         ev.Flow,
		//PushlishTime: time.Now(),
	}
	if Map_PublisherContains(w.Pub, ev.EventName) && ev.EventName != "general" {
		return w.Pub[ev.EventName].Publish(event, args...)
	} else {
		return w.Pub["main"].Publish(event, args...)
	}
}
func (w *Worker) PushEventAsync(ev event.Event, errorCh chan<- *e.Error, successChan chan<- string, args ...string) {
	event := event.Event{
		//EventID:      uuid.New(),
		EventName:   ev.EventName,
		EventData:   ev.EventData,
		Uid:         ev.Uid,
		EventHeader: ev.EventHeader,
		//SourceID:     w.worker_name,
		//Flow:         ev.Flow,
		//PushlishTime: time.Now(),
	}
	if Map_PublisherContains(w.Pub, ev.EventName) && ev.EventName != "general" {
		w.Pub[ev.EventName].PublishAsync(event, errorCh, successChan, args...)
	} else {
		w.Pub["main"].PublishAsync(event, errorCh, successChan, args...)
	}
}
func (w *Worker) LogItemGeneralSuccess(e ev.Event) error {
	err := w.log_item_general_success_pub.Publish(e)
	if err != nil {
		log.Error(err.Msg(), err.Key(), e)
	}
	return nil
}
func (w *Worker) LogItemSuccess(e ev.Event) error {
	err := w.log_item_success_pub.Publish(e)
	if err != nil {
		log.Error(err.Msg(), err.Key(), e)
	}
	return nil
}
func (w *Worker) GetServiceName(eventName string) (string, error) {
	return utils.GetServiceName(eventName)
}
func (w *Worker) GetServiceMethod(eventName string) (string, error) {
	return utils.GetServiceMethod(eventName)
}

func (w *Worker) InitialGenericGRPCClient(remote_services map[string]string, initConnection bool) {
	//
	w.Client = make(map[string]*grpc_client.GenericGRPCClient)
	//
	var err *e.Error
	for k, v := range remote_services {
		if k != "" {
			if initConnection {
				w.Client[k], err = grpc_client.NewGenericGRPCClient(v)
				if err != nil {
					log.ErrorF(err.Msg(), err.Key())
				} else {
					log.Info(fmt.Sprintf("Micro Client: %s->%s %s", k, v, " Initial success"))
				}
			} else {
				w.Client[k], err = grpc_client.NewGenericGRPCClientWithoutConnection(v)
				if err != nil {
					log.ErrorF(err.Msg(), err.Key())
				} else {
					log.Info(fmt.Sprintf("Micro Client: %s->%s %s", k, v, " Initial success"))
				}
			}
		}
	}
	//
}

func (w *Worker) GetDB(col_name string) (*mongo.Collection, *e.Error) {
	if w.Mgo.Cols[col_name] != nil {
		return w.Mgo.Cols[col_name], nil
	} else {
		return nil, e.New(fmt.Sprintf(" DB not initial: %s", col_name), "worker", "GetDB")
	}
}
func (w *Worker) GetClient(client_name string) (*grpc_client.GenericGRPCClient, *e.Error) {
	if w.Client[client_name] != nil {
		return w.Client[client_name], nil
	} else {
		return nil, e.New(fmt.Sprintf(" Micro Client not initial: %s", client_name), "worker", "GetClient")
	}
}
func (w *Worker) GetConfig() *vault.Vault {
	return w.Config
}
func (w *Worker) Clean() {
	w.Sub.Clean()
	w.Mgo.Clean()
}
func Map_PublisherContains(m map[string]*ed.EventDriven, item string) bool {
	if len(m) == 0 {
		return false
	}
	if _, ok := m[item]; ok {
		return true
	}
	return false
}
