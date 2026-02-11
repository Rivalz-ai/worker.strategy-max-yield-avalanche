package micro

import (
	"fmt"

	"google.golang.org/grpc/metadata"

	//"github.com/google/uuid"
	"context"
	"os"
	"strings"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/apm/apmelk"
	e "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/error"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/event"
	base "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/func"
	r "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/cache/redis"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/config/vault"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db/mongo"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/elasticsearch"
	ed "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/eventdriven"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/jwt"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log/metric"
	vault_cfg "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/pubsub/config"
	srv_cfg "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service"
	grpc "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service/micro/grpc"
	grpc_client "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service/micro/grpc/client"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	"github.com/mileusna/useragent"
	org_grpc "google.golang.org/grpc"
	//"time"
)

type UserAgent struct {
	Info       string //"Mozilla/5.0 (iPhone; CPU iPhone OS 10_3_2 like Mac OS X) AppleWebKit/603.2.4 (KHTML, like Gecko) Version/10.0 Mobile/14F89 Safari/602.1",
	AppName    string //Safari
	OS         string // Window,  iOS
	OSVersion  string //10.3.2
	Device     string //iPhone
	Version    string // 10.0
	DeviceType string //mobi , desktop, tablet
	Name       string //DeviceType+ Device+ OS + OSVersion +  AppName + Version
	IP         string
	Location   string
}
type Micro struct {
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
	//micro client
	Client map[string]*grpc_client.GenericGRPCClient
	//gRPC server
	GRPC *grpc.GRPCServer
	//global apm server
	apm_agent apmelk.APMAgent
	//enable Mongo => no need because if use mongo must implement models and paste to args

	//enable redis, default no init
	enable_redis bool
	//enable publisher, default no init
	enable_pub bool
	//enable generic micro client => no need because if use Generic micro  client, then must paste from args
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
-["generic_micro_client"]=
-["pub_schema"]: schema of publisher
-["sub_schema"]: schema of publisher
-["publisher_name"]: publisher name
-["redis_ws_event"]: true
args[2]: micro client list map[string]string (name - endpoint address)
*/
func (micro *Micro) Initial(service_name string, args ...interface{}) {

	//init vault config
	var config vault.Vault
	micro.Config = &config
	micro.Config.Initial(service_name)
	//
	hostname, err := os.Hostname()
	//
	if err != nil {
		log.Warn("Can not get Hostname :"+err.Error(), "HOST_NAME")
		micro.Id = micro.Config.GetServiceName()
	} else {
		micro.Id = fmt.Sprintf("%s-%s", micro.Config.GetServiceName(), hostname)
	}
	//
	micro.vault_service_path = strings.ReplaceAll(micro.Config.GetServiceName(), ".", "/")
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
	//init apm cleint, in apm client will get global vault config ENABLE ,  service config ap/ENABLE_APM
	micro.apm_agent.Initial(micro.Config)
	//
	cfg := srv_cfg.ArgsToMapConfig(args)
	if cfg != nil {
		//initial publisher
		if cfg["pub"] != nil {
			if utils.ItoBoolDefault(cfg["pub"]) {
				micro.enable_pub = true
			}
		}
		if cfg["redis"] != nil {
			if utils.ItoBoolDefault(cfg["redis"]) {
				micro.enable_redis = true
			}
		}
		if cfg["redis_ws_event"] != nil {
			if utils.ItoBoolDefault(cfg["redis_ws_event"]) {
				micro.enable_redis_ws_event = true
			}
		}
		if cfg["elasticsearch"] != nil {
			if utils.ItoBoolDefault(cfg["elasticsearch"]) {
				micro.enable_es = true
			}
		}
		if cfg["postgres"] != nil {
			if utils.ItoBoolDefault(cfg["postgres"]) {
				micro.enable_pg = true
			}
		}

		//initial mongodb
		if cfg["model"] != nil {
			models, err := utils.ItoDictionary(cfg["model"])
			if err != nil {
				log.ErrorF(err.Error(), "INITIAL_CONVERTION_MODEL")
			} else {
				err_init := micro.Mgo.Initial(micro.Config, models)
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
				err_init := micro.Influx.Initial(micro.Config, models)
				if err_init != nil {
					log.Warn(err_init.Msg(), err_init.Key())
					panic("Can not found InfluxDB config on VAULT: " + err_init.Key() + ":" + err_init.Msg())
				}
			}
		}
		//Generic Micro Client Init
		if cfg["generic_micro_client"] != nil {
			generic_remote_services, err := utils.ItoDictionaryS(cfg["generic_micro_client"])
			if err != nil {
				log.ErrorF(err.Error(), "INITIAL_CONVERTION_MODEL")
			} else {
				micro.InitialGenericGRPCClient(generic_remote_services, false)
			}
		}
	}

	//init publisher
	if micro.enable_pub {
		log.Info("2. Initialing Publisher")
		//find publisher list
		pubsubType := vault_cfg.GetPubSubType(micro.Config)
		for i := 0; i < len(args); i++ {
			if utils.GetType(args[i]) == "PubConfig" {
				PubConfig := utils.ValuePTR(args[i]).(*srv_cfg.PubConfig)
				if PubConfig.PubType != "" {
					pubsubType = PubConfig.PubType
				}
				break
			}
		}
		check, err_p := micro.Config.CheckPathExist(micro.vault_service_path + "/pub/" + pubsubType)
		if err_p != nil {
			log.ErrorF(err_p.Msg(), "CHECK_PATH_SERVICE")
		}
		//
		micro.Pub = make(map[string]*ed.EventDriven)
		if check { //custom publisher, list event
			event_list := micro.Config.ListItemByPath(micro.vault_service_path + "/pub/" + pubsubType)
			config_path := micro.vault_service_path + "/pub/" + pubsubType
			for _, event := range event_list {
				if !Map_PublisherContains(micro.Pub, event) && event != "general" {
					original_topic := event   //event=topic name
					if len(event_list) == 1 { //set default publish[main]
						event = "main"
					}
					micro.Pub[event] = &ed.EventDriven{}
					//micro.Pub[event].SetNoUpdatePublishTime(true)
					err := micro.Pub[event].InitialPublisherByPath(micro.Config, config_path, original_topic, micro.Id, args...)
					if err != nil {
						log.ErrorF(err.Msg(), "INIT_PUBLISHER")
					}
				}
			}
		} else { //
			path := micro.vault_service_path + "/pub/" + pubsubType
			check, err := micro.Config.CheckItemExist(path)
			if err != nil {
				log.ErrorF(err.Msg(), "CHECK_PUB_PATH")
			}
			if !check {
				log.ErrorF("Publisher config not found", "CHECK_PUB_PATH")
			}
			micro.Pub["main"] = &ed.EventDriven{}
			err_p := micro.Pub["main"].InitialPublisher(micro.Config, path, micro.Id, args...)
			if err_p != nil {
				log.ErrorF(err_p.Msg(), "INIT_PUBLISHER")
			}
		}
	}
	//init redis
	if micro.enable_redis {
		fmt.Println("=====Init Redis data:")
		redis, err_r := r.NewCacheHelper(micro.Config, micro.vault_service_path+"/redis")
		if err_r != nil {
			log.Error(err_r.Msg(), "INIT_REDIS")
		}
		fmt.Println("=====End Init Redis data")
		micro.Redis = redis
	}
	//init redis event websocket
	if micro.enable_redis_ws_event {
		fmt.Println("=====Init Redis Websocket Event:")
		redis_event, err_r := r.NewCacheHelper(micro.Config, "cache/redis_ws_event")
		if err_r != nil {
			log.Error(err_r.Msg(), "INIT_REDIS")
		}
		fmt.Println("=====End Init Redis Websocket Event")
		micro.RedisEvent = redis_event
	}
	//init elasticsearch
	if micro.enable_es {
		err := micro.Es.Initial(micro.Config)
		if err != nil {
			log.Error(err.Msg(), "INIT_ELASTICH_SEARCH")
		}
	}
	//init Postgres
	if micro.enable_pg {
		err := micro.Pg.Initial(micro.Config, srv_cfg.GetPgConfig(args))
		if err != nil {
			log.Error(err.Msg(), "INIT_POSTGRES")
		}
	}
	//grpc args
	var cfg_grpc = make(map[string]interface{})
	//declare grpc
	micro.GRPC = &grpc.GRPCServer{}
	//check apm_enable from vault is true

	if micro.apm_agent.GetEnableAPM() {
		cfg_grpc["enable_apm"] = true
	}
	//white list method
	if cfg["white_list_method"] != nil {
		cfg_grpc["white_list_method"] = cfg["white_list_method"]
	}
	//require authen enable
	if cfg["require_authen"] != nil {
		cfg_grpc["require_authen"] = cfg["require_authen"]
		require_authen, _ := utils.ItoBool(cfg_grpc["require_authen"])
		if require_authen {
			//init redis token, if user kill session, then the token of that session will push into this redis db
			fmt.Println("=====Init Redis Token:")
			redis_token, err_r := r.NewCacheHelper(micro.Config, "cache/redis_token")
			if err_r != nil {
				log.Error(err_r.Msg(), "INIT_REDIS")
			}
			fmt.Println("=====End Init Redis Token")
			micro.RedisToken = redis_token
			cfg_grpc["redis_token"] = micro.RedisToken
		}
	}
	//init grpc
	micro.GRPC.Initial(service_name, micro.Config, cfg_grpc)
	//
	//init metric
	err_m := metric.Initial(micro.Config, service_name)
	if err_m != nil {
		log.Warn(err_m.Error(), "InitMetrics")
	}

	//config

	//len(args)==4: influxdb
	/*
		if len(args)>3{
			if args[3] != nil {
				//init influxDB if we declare influxDB info in vault
				models, err := utils.ItoDictionary(args[3])
				if err != nil {
					log.ErrorF(err.Error(), "MICRO", "INITIAL_CONVERTION_MODEL")
				} else {
					err_init := micro.Influx.Initial(micro.Config, models)
					if err_init != nil {
						log.Warn(err_init.Msg(), err_init.Group(), err_init.Key())
					}
				}
			}
		}*/
}

func (micro *Micro) InitialGenericGRPCClient(remote_services map[string]string, initConnection bool) {
	//
	micro.Client = make(map[string]*grpc_client.GenericGRPCClient)
	//
	var err *e.Error
	for k, v := range remote_services {
		if k != "" {
			if initConnection {
				micro.Client[k], err = grpc_client.NewGenericGRPCClient(v)
				if err != nil {
					log.ErrorF(err.Msg(), err.Key())
				} else {
					log.Info(fmt.Sprintf("Micro Client: %s->%s %s", k, v, " Initial success"))
				}
			} else {
				micro.Client[k], err = grpc_client.NewGenericGRPCClientWithoutConnection(v)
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
func (micro *Micro) PushEvent(ev event.Event, args ...interface{}) *e.Error {
	event := event.Event{
		//EventID:      uuid.New(),
		EventName: ev.EventName,
		EventData: ev.EventData,
		Uid:       ev.Uid,
		//SourceID:     micro.Id,
		//Flow:         ev.Flow,
		//PushlishTime: time.Now(),
	}
	if Map_PublisherContains(micro.Pub, ev.EventName) && ev.EventName != "general" {
		return micro.Pub[ev.EventName].Publish(event, args...)
	} else {
		return micro.Pub["main"].Publish(event, args...)
	}
}

func (micro *Micro) GetID() string {
	return micro.Id
}

func (micro *Micro) GetDB(col_name string) (*mongo.Collection, *e.Error) {
	if micro.Mgo.Cols[col_name] != nil {
		return micro.Mgo.Cols[col_name], nil
	} else {
		return nil, e.New(fmt.Sprintf(" DB not initial: %s", col_name), "GET_MICRO_DB")
	}
}
func (micro *Micro) GetGenericMicroClient(client_name string) (*grpc_client.GenericGRPCClient, *e.Error) {
	if micro.Client[client_name] != nil {
		return micro.Client[client_name], nil
	} else {
		return nil, e.New(fmt.Sprintf(" Micro Client not initial: %s", client_name), "GET_GENERIC_MICRO_CLIENT")
	}
}
func (micro *Micro) GetService() *org_grpc.Server {
	return micro.GRPC.GetService()
}
func (micro *Micro) Start() {
	micro.GRPC.Start()
}
func (micro *Micro) SetEnableRedis(v bool) {
	micro.enable_redis = v
}
func (micro *Micro) SetEnableElasticSearch(v bool) {
	micro.enable_es = v
}
func (micro *Micro) SetEnablePostgres(v bool) {
	micro.enable_pg = v
}
func (micro *Micro) SetEnablePublisher(v bool) {
	micro.enable_pub = v
}
func (micro *Micro) AddMiddlewareFunc(f base.MiddlewareFn) {
	micro.GRPC.AddMiddlewareFunc(f)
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
func (micro *Micro) GetAccessToken(ctx context.Context) string {
	md, ok := metadata.FromIncomingContext(ctx)
	if ok {
		//jwt
		if md["authorization"] != nil {
			arr, err := utils.ItoSlice(md["authorization"])
			if err == nil {
				if len(arr) > 0 {
					arr1 := utils.Explode(utils.ItoString(arr[0]), " ")
					if len(arr1) > 1 { //need 2 element: "beear token"
						return arr1[1]
					}
				}
			}
		}
	}
	return ""
}

// some client not use JWT, they can use access key
func (micro *Micro) GetAccessKey(ctx context.Context) string {
	md, ok := metadata.FromIncomingContext(ctx)
	if ok {
		//access key
		if md["access_key"] != nil || md["ACCESS_KEY"] != nil {
			key := utils.ItoString(md["access_key"])
			if key == "" {
				key = utils.ItoString(md["ACCESS_KEY"])
			}
			if key != "" {
				return key
			}
		}
	}
	return ""
}
func (micro *Micro) GetAuthenInfo(ctx context.Context) *jwt.CustomClaims {
	md, ok := metadata.FromIncomingContext(ctx)
	token := ""
	if ok {
		//jwt
		if md["authorization"] != nil {
			arr, err := utils.ItoSlice(md["authorization"])
			if err == nil {
				if len(arr) > 0 {
					arr1 := utils.Explode(utils.ItoString(arr[0]), " ")
					if len(arr1) > 1 { //need 2 element: "beear token"
						token = arr1[1]
					}
				}
			}
		}
	}

	if token != "" { //jwt authen
		claims, err_v := jwt.VerifyJWTToken(micro.GRPC.GetTokenSecretKey(), token)
		if err_v != nil {
			return nil
		}
		return claims
	}
	return nil
}
func (micro *Micro) GetUserID(ctx context.Context) string {
	claims := micro.GetAuthenInfo(ctx)
	if claims != nil {
		return claims.UserID
	}
	return ""
}
func (micro *Micro) GetUserData(ctx context.Context) string {
	claims := micro.GetAuthenInfo(ctx)
	if claims != nil {
		return claims.Data
	}
	return ""
}
func (micro *Micro) GetRoleID(ctx context.Context) string {
	claims := micro.GetAuthenInfo(ctx)
	if claims != nil {
		return claims.RoleID
	}
	return ""
}
func (micro *Micro) GetOrgID(ctx context.Context) string {
	claims := micro.GetAuthenInfo(ctx)
	if claims != nil {
		return claims.OrgID
	}
	return ""
}
func (micro *Micro) GetSessionID(ctx context.Context) string {
	claims := micro.GetAuthenInfo(ctx)
	if claims != nil {
		return claims.SessionID
	}
	return ""
}
func (micro *Micro) GetUserAgent(ctx context.Context) *UserAgent {
	//
	md, ok := metadata.FromIncomingContext(ctx)
	userAgent := &UserAgent{}
	//extract UserAgent
	if ok {
		/*
			AppName string //Safari
			OS String // Window,  iOS
			OSVersion string //10.3.2
			Device string //iPhone
			Version string  // 10.0
			DeviceType string //mobi , desktop, tablet
		*/
		if md["user-agent"] != nil {
			arr, err := utils.ItoSlice(md["user-agent"])
			if err == nil {
				if len(arr) > 0 {
					userAgentString := utils.ItoString(arr[0])
					ua := useragent.Parse(userAgentString)
					userAgent.AppName = ua.Name
					userAgent.OS = ua.OS
					userAgent.Version = ua.Version
					userAgent.OSVersion = ua.OSVersion
					userAgent.Device = ua.Device
					if ua.Mobile {
						userAgent.DeviceType = "Mobile"
					} else if ua.Tablet {
						userAgent.DeviceType = "Tablet"
					} else if ua.Desktop {
						userAgent.DeviceType = "Desktop"
					} else if ua.Bot {
						userAgent.DeviceType = "Bot"
					}
					userAgent.Name = userAgent.DeviceType + " " + ua.Device + " " + ua.OS + " " + ua.OSVersion + " " + ua.Name + " " + ua.Version
					//parse IP
					ip := ""
					if md["x-forwarded-for"] != nil {
						arr, _ := utils.ItoSlice(md["x-forwarded-for"])
						if len(arr) > 0 {
							ip = utils.ItoString(arr[0])
						}
					}
					if ip == "" {
						if md["x-envoy-external-address"] != nil {
							arr, _ := utils.ItoSlice(md["x-envoy-external-address"])
							if len(arr) > 0 {
								ip = utils.ItoString(arr[0])
							}
						}
					}
					userAgent.IP = ip
					return userAgent
				}
			}
		}
	}
	return nil
}
func (micro *Micro) GetClientName(ctx context.Context) string {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ""
	}
	if md["client"] == nil {
		return ""
	}
	if len(md["client"]) == 0 {
		return ""
	}
	return md["client"][0]
}
