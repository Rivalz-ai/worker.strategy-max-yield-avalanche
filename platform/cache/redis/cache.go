package redis

import (
	"fmt"

	e "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/error"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/config/vault"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	"github.com/go-redis/redis"

	//"context"
	"time"
)

type CacheHelper interface {
	Exists(key string) (bool, *e.Error)
	Get(key string) (interface{}, *e.Error)
	GetConsistent(key string) (interface{}, *e.Error)
	GetInterface(key string, value interface{}) (interface{}, *e.Error)
	Set(key string, value interface{}, expiration time.Duration) *e.Error
	Del(key string) *e.Error
	Expire(key string, expiration time.Duration) *e.Error
	DelMulti(keys ...string) *e.Error
	GetKeysByPattern(pattern string) ([]string, uint64, *e.Error)
	SetNX(key string, value interface{}, expiration time.Duration) (bool, *e.Error)
	RenameKey(oldKey, newKey string) *e.Error
	GetType(key string) (string, *e.Error)
	Close() *e.Error
	IncreaseInt(key string, value int, expiration time.Duration) (int, *e.Error)
	SAdd(key string, value interface{}, expiration time.Duration) *e.Error
	SMembers(key string) ([]string, *e.Error)
	SRem(key string, value interface{}) *e.Error
	HIncrBy(key, field string, incr int64) *e.Error
	HGet(key, field string) (interface{}, *e.Error)
	Watch(fn func(*redis.Tx) error, key []string) *e.Error
	Keys(pattern string) ([]string, *e.Error)
	KeysConsistent(pattern string) ([]string, *e.Error)
	MGet(keys []string) ([]interface{}, *e.Error)
	IsAlive() bool
	CountRedisByPattern(pattern string) (int64, *e.Error)
	Incr(key string) (int64, *e.Error)
}

// CacheOption represents cache option
type CacheOption struct {
	Key   string
	Value interface{}
}

// default is DB 0
// args[0] : vault_config_path
func NewCacheHelper(vault *vault.Vault, args ...string) (CacheHelper, *e.Error) {
	//
	config_path := ""
	if len(args) > 0 {
		config_path = utils.ItoString(args[0])
	}
	globalConfig := GetConfig(vault, "cache/redis")
	localConfig := GetConfig(vault, config_path)
	config := MergeConfig(globalConfig, localConfig)
	if config["HOST"] == "" {
		return nil, e.New("HOST_IS_EMPTY", "INIT_REDIS")
	}
	addrs := utils.Explode(config["HOST"], ",")
	password := config["PASSWORD"]
	db := config["DB"]
	db_index := utils.StringToInt(db)
	if db_index < 0 { //default db
		db_index = 0
	}
	log.Info(fmt.Sprintf("Initialing Redis: %s-DB:%d", config["HOST"], db_index))
	if len(addrs) == 0 {
		return nil, e.New("Redis host not found", "REDIS", "NewCacheHelper")
	} else {
		if addrs[0] == "" {
			return nil, e.New("Redis host not found", "REDIS", "NewCacheHelper")
		}
	}
	//
	if len(addrs) > 1 {
		clusterClient, err := InitRedisCluster(addrs, password)
		if err != nil {
			panic("Redis error: " + err.Msg())
			return nil, err
		}
		fmt.Sprintf("Redis: %s %s", config["HOST"], " connected")
		return &ClusterRedisHelper{
			Client: clusterClient,
		}, nil
	}
	client, err := InitRedis(addrs[0], password, db_index)
	if err != nil {
		panic("Redis error: " + err.Msg())
		return nil, err
	}
	log.Info(fmt.Sprintf("Redis: %s %s", config["HOST"], " connected"))
	var nodes []*redis.Client
	if config["CLUSTER"] != "" {
		arr := utils.Explode(config["CLUSTER"], ",")
		if len(arr) > 0 {
			for _, ip := range arr {
				node_client, err := InitRedis(ip, password, db_index)
				if err != nil {
					log.Warn(err.Error(), "CLUSTER_CONNECT", ip)
					continue
				}
				nodes = append(nodes, node_client)
			}
		}
	}
	return &RedisHelper{
		Client: client,
		Nodes:  nodes,
	}, nil
}

func NewCacheHelperWithConfig(addrs []string, password string, db_index int) (CacheHelper, *e.Error) {
	//
	if len(addrs) > 1 {
		clusterClient, err := InitRedisCluster(addrs, password)
		if err != nil {
			return nil, err
		}

		return &ClusterRedisHelper{
			Client: clusterClient,
		}, nil
	}
	client, err := InitRedis(addrs[0], password, db_index)
	if err != nil {
		return nil, err
	}

	return &RedisHelper{
		Client: client,
	}, nil
}
