package main

import (
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/cache/redis"
	//"time"
)

func main() {
	redis_ips := []string{"keydb-cr.treehouse.internal:6379"}
	c, err := redis.NewCacheHelperWithConfig(redis_ips, "", 15)
	if err != nil {
		panic(err.Error())
	}
	//cache.Set("key1",0,0)
	//v,_:=cache.Get("key1")
	//fmt.Println("Key1:",v)
	//cache.Set("key1", "value1",0)
	//for i:=0;i<60;i++{
	//	_,err:=cache.GetWatch("key1")
	//	fmt.Println("Key1 err:",err)
	//fmt.Println("Key1:",value)
	//	v,_=cache.Get("key1")
	//	fmt.Println("Key1:",v)
	//time.Sleep(1 * time.Second)
	//}
	//res,err:=c.IncreaseInt("test",1)
	//fmt.Println(err)
	//fmt.Println(res)
	//
	//var incrBy = rd.NewScript(`
	//local key = KEYS[1]
	//local change = ARGV[1]
	//
	//local value = redis.call("GET", key)
	//if not value then
	//value = 0
	//end
	//
	//value = value + change
	//redis.call("SET", key, value)
	//
	//return value
	//`)
	//keys := []string{"my_counter"}
	//values := []interface{}{+1}
	r := c.(*redis.RedisHelper)

	count, err := r.CountRedisByPattern("live-pnl:*")
	if err != nil {
		panic(err.Error())
	}

	println("total:", count)

	//num, err_r := incrBy.Run(r.Client, keys, values...).Int()
	//fmt.Println(num)
	//fmt.Println(err_r)
}
