package redis

import (
	//"context"
	"encoding/json"
	"errors"
	"reflect"
	"time"

	//"fmt"
	e "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/error"
	"github.com/go-redis/redis"
)

type RedisHelper struct {
	Client *redis.Client   //main node or proxy
	Nodes  []*redis.Client //
}

func (h *RedisHelper) CountRedisByPattern(pattern string) (int64, *e.Error) {
	if h.Client == nil {
		return 0, e.New("Redis Client is null", "REDIS", "REDIS CountRedisByPattern")
	}

	var (
		count  int64  = 0
		limit  int64  = 500
		cursor uint64 = 0
	)

	for {
		keys, cursor, err := h.Client.Scan(cursor, pattern, limit).Result()
		if err != nil {
			return 0, e.New(err.Error(), "REDIS", "GET KEYS REDIS")
		}

		count = count + int64(len(keys))

		if cursor == 0 {
			break
		}
	}

	return count, nil
}

func InitRedis(addr, password string, db_index int) (*redis.Client, *e.Error) {
	client := redis.NewClient(&redis.Options{
		Addr:       addr,
		Password:   password, // no password set
		DB:         db_index, // use default DB
		MaxRetries: 3,
		//PoolTimeout:  2 * time.Minute,
		PoolSize:           1000,
		IdleTimeout:        1 * time.Minute,
		ReadTimeout:        10 * time.Second,
		WriteTimeout:       10 * time.Second,
		IdleCheckFrequency: time.Second * 5,
	})
	_, err := client.Ping().Result()
	if err != nil {
		return nil, e.New(err.Error(), "REDIS", "INIT REDIS")
	}
	//try set key
	_, err = client.Set("sdk-check-alive", "true", 1*time.Second).Result()
	if err != nil {
		return nil, e.New(err.Error(), "REDIS", "INIT REDIS")
	}
	return client, nil
}

func (h *RedisHelper) IsAlive() bool {
	if h.Client == nil {
		return false
	}

	if _, err := h.Client.Ping().Result(); err != nil {
		return false
	}

	return true
}

func (h *RedisHelper) Close() *e.Error {
	if h.Client != nil {
		err := h.Client.Close()
		if err != nil {
			return e.New(err.Error(), "REDIS", "CLOSE REDIS")
		}
	}
	return nil
}

func (h *RedisHelper) Exists(key string) (bool, *e.Error) {
	if h.Client == nil {
		return false, e.New("Redis Client is null", "REDIS", "EXIST REDIS")
	}
	indicator, err := h.Client.Exists(key).Result()
	if err != nil {
		return false, e.New(err.Error(), "REDIS", "EXIST REDIS")
	}
	if indicator <= 0 {
		return false, nil
	}
	return true, nil
}

func (h *RedisHelper) Get(key string) (interface{}, *e.Error) {
	if h.Client == nil {
		return nil, e.New("Redis Client is null", "REDIS", "REDIS GET")
	}
	data, err := h.Client.Get(key).Result()
	if err != nil {
		return nil, e.New(err.Error(), "REDIS", "GET_KEY")
	}
	var value interface{}
	err = json.Unmarshal([]byte(data), &value)
	if err != nil {
		return nil, e.New(err.Error(), "REDIS", "GET_KEY")
	}
	return value, nil
}

// return new value of key after increase old value
func (h *RedisHelper) IncreaseInt(key string, value int, expiration time.Duration) (int, *e.Error) {
	if h.Client == nil {
		return 0, e.New("Redis Client is null", "REDIS", "REDIS GET")
	}
	res := 0
	//
	err := h.Client.Watch(func(tx *redis.Tx) error {
		n, err := tx.Get(key).Int()
		if err != nil && err != redis.Nil {
			return err
		}

		_, err = tx.Pipelined(func(pipe redis.Pipeliner) error {
			res = n + value
			pipe.Set(key, res, expiration)
			return nil
		})
		return err
	}, key)
	//
	if err != nil {
		return 0, e.New(err.Error(), "REDIS", "IncreaseInt")
	}
	return res, nil
}
func (h *RedisHelper) GetInterface(key string, value interface{}) (interface{}, *e.Error) {
	if h.Client == nil {
		return nil, e.New("Redis Client is null", "REDIS", "REDIS GetInterface")
	}
	data, err := h.Client.Get(key).Result()
	if err != nil {
		return nil, e.New(err.Error(), "REDIS", "GET INTERFACE REDIS")
	}

	typeValue := reflect.TypeOf(value)
	kind := typeValue.Kind()

	var outData interface{}
	switch kind {
	case reflect.Ptr, reflect.Struct, reflect.Slice:
		outData = reflect.New(typeValue).Interface()
	default:
		outData = reflect.Zero(typeValue).Interface()
	}
	err = json.Unmarshal([]byte(data), &outData)
	if err != nil {
		return nil, e.New(err.Error(), "REDIS", "GET INTERFACE REDIS")
	}

	switch kind {
	case reflect.Ptr, reflect.Struct, reflect.Slice:
		outDataValue := reflect.ValueOf(outData)

		if reflect.Indirect(reflect.ValueOf(outDataValue)).IsZero() {
			return nil, e.New(errors.New("Get redis nil result").Error(), "REDIS", "GET INTERFACE REDIS")
		}
		if outDataValue.IsZero() {
			return outDataValue.Interface(), nil
		}
		return outDataValue.Elem().Interface(), nil
	}
	var outValue = outData
	if reflect.TypeOf(outData).ConvertibleTo(typeValue) {
		outValueConverted := reflect.ValueOf(outData).Convert(typeValue)
		outValue = outValueConverted.Interface()
	}
	return outValue, nil
}

func (h *RedisHelper) Set(key string, value interface{}, expiration time.Duration) *e.Error {
	if h.Client == nil {
		return e.New("Redis Client is null", "REDIS", "REDIS Set")
	}
	data, err := json.Marshal(value)
	if err != nil {
		return e.New(err.Error(), "REDIS", "SET REDIS")
	}

	_, err = h.Client.Set(key, string(data), expiration).Result()
	if err != nil {
		return e.New(err.Error(), "REDIS", "SET REDIS")
	}
	return nil
}

func (h *RedisHelper) SetNX(key string, value interface{}, expiration time.Duration) (bool, *e.Error) {
	if h.Client == nil {
		return false, e.New("Redis Client is null", "REDIS", "REDIS SetNX")
	}
	var isSuccessful bool
	data, err := json.Marshal(value)
	if err != nil {
		return false, e.New(err.Error(), "REDIS", "SETNX REDIS")
	}

	isSuccessful, err = h.Client.SetNX(key, string(data), expiration).Result()
	if err != nil {
		return false, e.New(err.Error(), "REDIS", "SETNX REDIS")
	}
	return isSuccessful, nil
}

func (h *RedisHelper) Del(key string) *e.Error {
	if h.Client == nil {
		return e.New("Redis Client is null", "REDIS", "REDIS Del")
	}
	_, err := h.Client.Del(key).Result()
	if err != nil {
		return e.New(err.Error(), "REDIS", "DEL REDIS")
	}
	return nil
}

func (h *RedisHelper) Expire(key string, expiration time.Duration) *e.Error {
	if h.Client == nil {
		return e.New("Redis Client is null", "REDIS", "REDIS Expire")
	}
	_, err := h.Client.Expire(key, expiration).Result()
	if err != nil {
		return e.New(err.Error(), "REDIS", "EXPIRE REDIS")
	}
	return nil
}

func (h *RedisHelper) DelMulti(keys ...string) *e.Error {
	if h.Client == nil {
		return e.New("Redis Client is null", "REDIS", "REDIS DelMulti")
	}
	var err error
	pipeline := h.Client.TxPipeline()
	pipeline.Del(keys...)
	_, err = pipeline.Exec()
	if err != nil {
		e.New(err.Error(), "REDIS", "DEL MULTIPLE REDIS")
	}
	return nil
}

func (h *RedisHelper) GetKeysByPattern(pattern string) ([]string, uint64, *e.Error) {
	if h.Client == nil {
		return nil, 0, e.New("Redis Client is null", "REDIS", "REDIS GetKeysByPattern")
	}
	var (
		keys   []string
		cursor uint64 = 0
		limit  int64  = 100
	)
	for {
		var temp_keys []string
		temp_keys, cursor, err := h.Client.Scan(cursor, pattern, limit).Result()
		if err != nil {
			return nil, 0, e.New(err.Error(), "REDIS", "GET KEYS REDIS")
		}

		keys = append(keys, temp_keys...)

		if cursor == 0 {
			break
		}
	}

	return keys, cursor, nil
}

func (h *RedisHelper) RenameKey(oldkey, newkey string) *e.Error {
	if h.Client == nil {
		return e.New("Redis Client is null", "REDIS", "REDIS RenameKey")
	}
	var err error
	_, err = h.Client.Rename(oldkey, newkey).Result()
	return e.New(err.Error(), "REDIS", "RENAME KEY REDIS")
}

func (h *RedisHelper) GetType(key string) (string, *e.Error) {
	if h.Client == nil {
		return "", e.New("Redis Client is null", "REDIS", "REDIS GetType")
	}
	typeK, err := h.Client.Type(key).Result()
	if err != nil {
		return "", e.New(err.Error(), "REDIS", "GET TYPE REDIS")
	}
	return typeK, nil
}

func (h *RedisHelper) SAdd(key string, value interface{}, expiration time.Duration) *e.Error {
	if h.Client == nil {
		return e.New("Redis Client is null", "REDIS", "REDIS SADD")
	}

	data, err := json.Marshal(value)
	if err != nil {
		return e.New(err.Error(), "REDIS", "SADD REDIS")
	}

	_, err = h.Client.SAdd(key, string(data), expiration).Result()
	if err != nil {
		return e.New(err.Error(), "REDIS", "SADD REDIS")
	}
	return nil
}

func (h *RedisHelper) SMembers(key string) ([]string, *e.Error) {
	if h.Client == nil {
		return nil, e.New("Redis Client is null", "REDIS", "REDIS SMember")
	}

	data, err := h.Client.SMembers(key).Result()
	if err != nil {
		return nil, e.New(err.Error(), "REDIS", "SMember REDIS")
	}

	return data, nil
}

func (h *RedisHelper) SRem(key string, value interface{}) *e.Error {
	if h.Client == nil {
		return e.New("Redis Client is null", "REDIS", "REDIS SRem")
	}

	data, err := json.Marshal(value)
	if err != nil {
		return e.New(err.Error(), "REDIS", "SRem REDIS")
	}

	_, err = h.Client.SRem(key, string(data)).Result()
	if err != nil {
		return e.New(err.Error(), "REDIS", "SRem REDIS")
	}
	return nil
}

func (h *RedisHelper) HIncrBy(key, field string, incr int64) *e.Error {
	if h.Client == nil {
		return e.New("Redis Client is null", "REDIS", "REDIS HIncrBy")
	}

	_, err := h.Client.HIncrBy(key, field, incr).Result()
	if err != nil {
		return e.New(err.Error(), "REDIS", "HIncrBy REDIS")
	}
	return nil
}

func (h *RedisHelper) HGet(key, field string) (interface{}, *e.Error) {
	if h.Client == nil {
		return nil, e.New("Redis Client is null", "REDIS", "REDIS HGet")
	}

	data, err := h.Client.HGet(key, field).Result()
	if err != nil {
		return nil, e.New(err.Error(), "REDIS", "HGet")
	}

	var value interface{}
	err = json.Unmarshal([]byte(data), &value)
	if err != nil {
		return nil, e.New(err.Error(), "REDIS", "HGet")
	}

	return value, nil
}

func (h *RedisHelper) Watch(fn func(*redis.Tx) error, keys []string) *e.Error {
	if h.Client == nil {
		return e.New("Redis Client is null", "REDIS", "REDIS Watch")
	}

	err := h.Client.Watch(fn, keys...)
	if err != nil {
		return e.New(err.Error(), "REDIS", "Watch")
	}

	return nil
}

func (h *RedisHelper) Keys(pattern string) ([]string, *e.Error) {
	if h.Client == nil {
		return nil, e.New("Redis Client is null", "REDIS", "REDIS Watch")
	}

	data, err := h.Client.Keys(pattern).Result()
	if err != nil {
		return nil, e.New(err.Error(), "REDIS", "Keys")
	}

	return data, nil
}

func (h *RedisHelper) MGet(keys []string) ([]interface{}, *e.Error) {
	if h.Client == nil {
		return nil, e.New("Redis Client is null", "REDIS", "REDIS GET MULTI")
	}

	if len(keys) == 0 {
		return nil, e.New("list keys is null", "REDIS", "REDIS GET MULTI")
	}

	data, err := h.Client.MGet(keys...).Result()
	if err != nil {
		return nil, e.New(err.Error(), "REDIS", "GET MULTI")
	}

	return data, nil
}
func (h *RedisHelper) GetConsistent(key string) (interface{}, *e.Error) {
	if len(h.Nodes) == 0 {
		return h.Get(key)
	}
	//
	result := make(chan interface{})
	error_chan := make(chan error, len(h.Nodes))
	notfound_chan := make(chan bool, len(h.Nodes))
	notfound_result := make(chan bool)
	error_result := make(chan error)
	exit1 := make(chan bool)
	exit2 := make(chan bool)
	//read data from all nodes
	for _, node := range h.Nodes {
		go func(node *redis.Client, key string) {
			//
			data, err := node.Get(key).Result()
			//
			if err != nil {
				error_chan <- err
			} else if data != "" {
				//fmt.Println("result at node :",i)
				var v interface{}
				err = json.Unmarshal([]byte(data), &v)
				if err != nil {
					error_chan <- err
				}
				//
				result <- v
			} else {
				notfound_chan <- true
			}
		}(node, key)
	}
	//when num of error = len(nodes) mean all node return error then return error as final
	go func() {
		counter := 0
		var err error
		for counter < len(h.Nodes) {
			select {
			case err = <-error_chan:
				//fmt.Println("err ",err)
				counter++
			case <-exit1:
				return
			}
		}
		error_result <- err
	}()
	//when num of not found = len(nodes mean all node not exist)
	go func() {
		counter := 0
		for counter < len(h.Nodes) {
			select {
			case <-notfound_chan:
				counter++
			case <-exit2:
				return
			}
		}
		notfound_result <- false
	}()
	//
	select {
	case value := <-result:
		exit1 <- true
		exit2 <- true
		return value, nil
	case err := <-error_result:
		exit2 <- true
		return nil, e.New(err.Error(), "GET_CONSISTENT")
	case <-notfound_result:
		exit1 <- true
		return nil, nil
	}
}

func (h *RedisHelper) KeysConsistent(pattern string) ([]string, *e.Error) {
	if len(h.Nodes) == 0 {
		return h.Keys(pattern)
	}
	//
	result := make(chan []string)
	error_chan := make(chan error, len(h.Nodes))
	notfound_chan := make(chan bool, len(h.Nodes))
	notfound_result := make(chan bool)
	error_result := make(chan error)
	exit1 := make(chan bool)
	exit2 := make(chan bool)
	//read data from all nodes
	for _, node := range h.Nodes {
		go func(node *redis.Client, pattern string) {
			//
			data, err := node.Keys(pattern).Result()
			//
			if err != nil {
				error_chan <- err
			} else if data != nil {
				result <- data
			} else {
				notfound_chan <- true
			}
		}(node, pattern)
	}
	//when num of error = len(nodes) mean all node return error then return error as final
	go func() {
		counter := 0
		var err error
		for counter < len(h.Nodes) {
			select {
			case err = <-error_chan:
				//fmt.Println("err ",err)
				counter++
			case <-exit1:
				return
			}
		}
		error_result <- err
	}()
	//when num of not found = len(nodes mean all node not exist)
	go func() {
		counter := 0
		for counter < len(h.Nodes) {
			select {
			case <-notfound_chan:
				counter++
			case <-exit2:
				return
			}
		}
		notfound_result <- false
	}()
	//
	select {
	case value := <-result:
		exit1 <- true
		exit2 <- true
		return value, nil
	case err := <-error_result:
		exit2 <- true
		return nil, e.New(err.Error(), "GET_CONSISTENT")
	case <-notfound_result:
		exit1 <- true
		return nil, nil
	}
}

func (h *RedisHelper) Incr(key string) (int64, *e.Error) {
	if h.Client == nil {
		return 0, e.New("Redis Client is null", "REDIS", "REDIS Incr")
	}

	res := int64(0)
	err := h.Client.Watch(func(tx *redis.Tx) error {
		n, err := tx.Incr(key).Result()
		if err != nil {
			return e.New(err.Error(), "REDIS", "Incr REDIS")
		}

		res = n
		return err
	}, key)

	if err != nil {
		return 0, e.New(err.Error(), "REDIS", "Incr REDIS")
	}

	return res, nil
}
