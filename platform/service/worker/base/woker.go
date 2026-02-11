package worker

import (
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/apm/apmelk"
	e "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/error"
	base "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/func"
	r "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/cache/redis"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/config/vault"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db/mongo"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/elasticsearch"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	pub_cfg "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/pubsub/config"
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
	//
	Mgo db.MongoDB
	//influxdb
	Influx db.InfluxDB
	//Redis
	Redis r.CacheHelper
	//micro client
	Client map[string]*grpc_client.GenericGRPCClient
	//enable redis, default no init
	enable_redis bool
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
-model=map[string]interface{} => mongo db
-model_influx = map[string]interface{} => influx db
-apm = true =>enable APM server
*/
func (w *Worker) Initial(worker_name string, args ...interface{}) {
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
	service_path := fmt.Sprintf("%s/%s", "workers", worker_name)
	if log.LogMode() != 2 { // not in local, locall just output log to std
		log_dest := w.Config.ReadVAR("logger/general/LOG_DEST")
		if log_dest == "kafka" {
			config_map := pub_cfg.GetConfig(w.Config, "logger/kafka")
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
	//
	if cfg != nil {
		if cfg["redis"] != nil {
			if utils.ItoBoolDefault(cfg["redis"]) {
				w.enable_redis = true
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
		return nil, e.New(fmt.Sprintf(" DB not initial: %s", col_name), "workers", "GetDB")
	}
}
func (w *Worker) GetClient(client_name string) (*grpc_client.GenericGRPCClient, *e.Error) {
	if w.Client[client_name] != nil {
		return w.Client[client_name], nil
	} else {
		return nil, e.New(fmt.Sprintf(" Micro Client not initial: %s", client_name), "workers", "GetClient")
	}
}
func (w *Worker) GetConfig() *vault.Vault {
	return w.Config
}
func (w *Worker) Clean() {
	w.Mgo.Clean()
}
