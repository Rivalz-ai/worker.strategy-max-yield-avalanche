package http

import (
	"fmt"

	"github.com/gin-gonic/gin"

	//"github.com/google/uuid"
	//"context"
	"os"
	"strings"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/apm/apmelk"
	e "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/error"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/event"
	r "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/cache/redis"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/config/vault"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db/mongo"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/elasticsearch"
	ed "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/eventdriven"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log/metric"
	vault_cfg "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/pubsub/config"
	srv_cfg "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service/http/httpserver"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	//"time"
)

type Http struct {
	Id string
	//
	vault_service_path string
	//key-value store management
	Config *vault.Vault
	//db map[string]dbconnection
	Mgo db.MongoDB
	//influxdb
	Influx db.InfluxDB
	//event
	Pub map[string]*ed.EventDriven
	//Redis
	Redis r.CacheHelper
	//Redis WS Event store
	RedisEvent r.CacheHelper
	//Redis access token inactive
	RedisToken r.CacheHelper
	//global apm server
	apm_agent apmelk.APMAgent
	//enable Mongo => no need because if use mongo must implement models and paste to args
	//http server
	HTTP   *httpserver.HTTPServer
	Router *gin.Engine
	//enable redis, default no init
	enable_redis bool
	//enable publisher, default no init
	enable_pub bool
	//enable generic http client => no need because if use Generic http  client, then must paste from args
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

/*
- route white list: args[0]=[]string, no need verify token in grpc middleware
args[0]: config list
args[1]: not exist || exist && true then initial publisher, else don't implement publisher
cfg map[string]interface{}
-["pub"]: true => enable publisher or use SetEnablePublisher(true)
-["redis"]: true => enable redis or use SetEnableRedis(true)
-["apm"]: true => enable APM or use SetEnableAPM(true)
-["white_list_method"]=[]string
-["model"]=map[string]interface{} => mongo db
-["model_influx"] = map[string]interface{} => influx db
-["generic_http_client"]=
-["pub_schema"]: schema of publisher
-["sub_schema"]: schema of publisher
-["publisher_name"]: publisher name
-["redis_ws_event"]: true
args[2]: http client list map[string]string (name - endpoint address)
*/
func (http *Http) Initial(service_name string, args ...interface{}) {

	//init vault config
	var config vault.Vault
	http.Config = &config
	http.Config.Initial(service_name)
	//
	hostname, err := os.Hostname()
	//
	if err != nil {
		log.Warn("Can not get Hostname :"+err.Error(), "HOST_NAME")
		http.Id = http.Config.GetServiceName()
	} else {
		http.Id = fmt.Sprintf("%s-%s", http.Config.GetServiceName(), hostname)
	}
	//
	http.vault_service_path = strings.ReplaceAll(http.Config.GetServiceName(), ".", "/")
	//read local config
	/*
		var cfg map[string]interface{}
		if len(args) > 0 {
			var err error
			cfg, err = utils.ItoDictionary(args[0])
			if err != nil {
				log.Warn(err.Error(), "CONVERT_INTERFACE_MAP")
			}
		}*/
	//
	//init apm cleint, in apm client will get global vault config ENABLE ,  service config ap/ENABLE_APM
	http.apm_agent.Initial(http.Config)
	//
	cfg := srv_cfg.ArgsToMapConfig(args)
	if cfg != nil {
		//initial publisher
		if cfg["pub"] != nil {
			if utils.ItoBoolDefault(cfg["pub"]) {
				http.enable_pub = true
			}
		}
		if cfg["redis"] != nil {
			if utils.ItoBoolDefault(cfg["redis"]) {
				http.enable_redis = true
			}
		}
		if cfg["redis_ws_event"] != nil {
			if utils.ItoBoolDefault(cfg["redis_ws_event"]) {
				http.enable_redis_ws_event = true
			}
		}
		if cfg["elasticsearch"] != nil {
			if utils.ItoBoolDefault(cfg["elasticsearch"]) {
				http.enable_es = true
			}
		}
		if cfg["postgres"] != nil {
			if utils.ItoBoolDefault(cfg["postgres"]) {
				http.enable_pg = true
			}
		}

		//initial mongodb
		if cfg["model"] != nil {
			models, err := utils.ItoDictionary(cfg["model"])
			if err != nil {
				log.ErrorF(err.Error(), "INITIAL_CONVERTION_MODEL")
			} else {
				err_init := http.Mgo.Initial(http.Config, models)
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
				err_init := http.Influx.Initial(http.Config, models)
				if err_init != nil {
					log.Warn(err_init.Msg(), err_init.Key())
					panic("Can not found InfluxDB config on VAULT: " + err_init.Key() + ":" + err_init.Msg())
				}
			}
		}
	}

	//init publisher
	if http.enable_pub {
		log.Info("2. Initialing Publisher")
		//find publisher list
		pubsubType := vault_cfg.GetPubSubType(http.Config)
		for i := 0; i < len(args); i++ {
			if utils.GetType(args[i]) == "PubConfig" {
				PubConfig := utils.ValuePTR(args[i]).(*srv_cfg.PubConfig)
				if PubConfig.PubType != "" {
					pubsubType = PubConfig.PubType
				}
				break
			}
		}
		check, err_p := http.Config.CheckPathExist(http.vault_service_path + "/pub/" + pubsubType)
		if err_p != nil {
			log.ErrorF(err_p.Msg(), "CHECK_PATH_SERVICE")
		}
		//
		http.Pub = make(map[string]*ed.EventDriven)
		if check { //custom publisher, list event
			event_list := http.Config.ListItemByPath(http.vault_service_path + "/pub/" + pubsubType)
			config_path := http.vault_service_path + "/pub/" + pubsubType
			for _, event := range event_list {
				if !Map_PublisherContains(http.Pub, event) && event != "general" {
					original_topic := event   //event=topic name
					if len(event_list) == 1 { //set default publish[main]
						event = "main"
					}
					http.Pub[event] = &ed.EventDriven{}
					//http.Pub[event].SetNoUpdatePublishTime(true)
					err := http.Pub[event].InitialPublisherByPath(http.Config, config_path, original_topic, http.Id, args...)
					if err != nil {
						log.ErrorF(err.Msg(), "INIT_PUBLISHER")
					}
				}
			}
		} else { //
			path := http.vault_service_path + "/pub/" + pubsubType
			check, err := http.Config.CheckItemExist(path)
			if err != nil {
				log.ErrorF(err.Msg(), "CHECK_PUB_PATH")
			}
			if !check {
				log.ErrorF("Publisher config not found", "CHECK_PUB_PATH")
			}
			http.Pub["main"] = &ed.EventDriven{}
			err_p := http.Pub["main"].InitialPublisher(http.Config, path, http.Id, args...)
			if err_p != nil {
				log.ErrorF(err_p.Msg(), "INIT_PUBLISHER")
			}
		}
	}
	//init redis
	if http.enable_redis {
		fmt.Println("=====Init Redis data:")
		redis, err_r := r.NewCacheHelper(http.Config, http.vault_service_path+"/redis")
		if err_r != nil {
			log.Error(err_r.Msg(), "INIT_REDIS")
		}
		fmt.Println("=====End Init Redis data")
		http.Redis = redis
	}
	//init redis event websocket
	if http.enable_redis_ws_event {
		fmt.Println("=====Init Redis Websocket Event:")
		redis_event, err_r := r.NewCacheHelper(http.Config, "cache/redis_ws_event")
		if err_r != nil {
			log.Error(err_r.Msg(), "INIT_REDIS")
		}
		fmt.Println("=====End Init Redis Websocket Event")
		http.RedisEvent = redis_event
	}
	//init elasticsearch
	if http.enable_es {
		err := http.Es.Initial(http.Config)
		if err != nil {
			log.Error(err.Msg(), "INIT_ELASTICH_SEARCH")
		}
	}
	//init Postgres
	if http.enable_pg {
		err := http.Pg.Initial(http.Config, srv_cfg.GetPgConfig(args))
		if err != nil {
			log.Error(err.Msg(), "INIT_POSTGRES")
		}
	}
	//grpc args
	var cfg_http = make(map[string]interface{})
	//declare grpc
	http.HTTP = &httpserver.HTTPServer{}
	//check apm_enable from vault is true

	if http.apm_agent.GetEnableAPM() {
		cfg_http["enable_apm"] = true
	}
	//white list method
	if cfg["white_list_method"] != nil {
		cfg_http["white_list_method"] = cfg["white_list_method"]
	}
	//require authen enable
	if cfg["require_authen"] != nil {
		cfg_http["require_authen"] = cfg["require_authen"]
		require_authen, _ := utils.ItoBool(cfg_http["require_authen"])
		if require_authen {
			//init redis token, if user kill session, then the token of that session will push into this redis db
			fmt.Println("=====Init Redis Token:")
			redis_token, err_r := r.NewCacheHelper(http.Config, "cache/redis_token")
			if err_r != nil {
				log.Error(err_r.Msg(), "INIT_REDIS")
			}
			fmt.Println("=====End Init Redis Token")
			http.RedisToken = redis_token
			cfg_http["redis_token"] = http.RedisToken
		}
	}
	//init http
	http.HTTP.Initial(service_name, http.Config, cfg_http)
	//
	//init metric
	err_m := metric.Initial(http.Config, service_name)
	//set router
	http.Router = http.HTTP.Gin
	if err_m != nil {
		log.Warn(err_m.Error(), "InitMetrics")
	}
}

func (http *Http) PushEvent(ev event.Event) *e.Error {
	event := event.Event{
		//EventID:      uuid.New(),
		EventName: ev.EventName,
		EventData: ev.EventData,
		Uid:       ev.Uid,
		//SourceID:     http.Id,
		//Flow:         ev.Flow,
		//PushlishTime: time.Now(),
	}
	if Map_PublisherContains(http.Pub, ev.EventName) && ev.EventName != "general" {
		return http.Pub[ev.EventName].Publish(event)
	} else {
		return http.Pub["main"].Publish(event)
	}
}

func (http *Http) GetID() string {
	return http.Id
}
func (http *Http) GetDB(col_name string) (*mongo.Collection, *e.Error) {
	if http.Mgo.Cols[col_name] != nil {
		return http.Mgo.Cols[col_name], nil
	} else {
		return nil, e.New(fmt.Sprintf(" DB not initial: %s", col_name), "GET_HTTP_DB")
	}
}

func (http *Http) Start() {
	http.HTTP.Start()
}
func (http *Http) SetEnableRedis(v bool) {
	http.enable_redis = v
}
func (http *Http) SetEnableElasticSearch(v bool) {
	http.enable_es = v
}
func (http *Http) SetEnablePostgres(v bool) {
	http.enable_pg = v
}
func (http *Http) SetEnablePublisher(v bool) {
	http.enable_pub = v
}
func (http *Http) AddMiddlewareFunc(f gin.HandlerFunc) {
	http.HTTP.AddMiddlewareFunc(f)
}
func (http *Http) AuthMiddleware() gin.HandlerFunc {
	return http.HTTP.AuthMiddleware()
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
