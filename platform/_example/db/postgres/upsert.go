package main

import (
	"fmt"
	"time"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service/micro"
)

type Server struct {
	micro.Micro
}

func main() {
	pg_config := service.PostgresConfig{
		Enable: true,
	}
	server.Initial("micro.client-resource.test", pg_config)

	//1. use map[string]interface{}
	row_map := map[string]interface{}{
		"time":   time.Now().UTC(),
		"field1": 2,
		"field2": "test2",
		"v2":     false,
	}
	var primary_key []string
	primary_key = append(primary_key, "field1")
	primary_key = append(primary_key, "time")
	//
	is_upsert, err := server.Pg.Upsert("test", row_map, primary_key)
	//is_upsert = true if update, false if insert new
	fmt.Println(err)
	fmt.Println(new_id) // new_id >0 if table has "id" field is primary & auto increastment
	//2. use struct
	type Test struct {
		Time   *time.Time `json:"time,omitempty"`
		Field1 int        `json:"field1,omitempty"`
		Field2 string     `json:"field2,omitempty"`
		V2     bool       `json:"v2,omitempty"`
	}
	row_struct := &Test{
		Time:   time.Now().UTC(),
		Field1: 11,
		Field2: "test15",
		V2:     true,
	}
	var primary_key []string
	primary_key = append(primary_key, "field1")
	primary_key = append(primary_key, "time")
	//
	is_upsert, err := server.Pg.Upsert("test", row_struct, primary_key)
	//is_upsert = true if update, false if insert new
	fmt.Println(err)
	fmt.Println(new_id) // new_id >0 if table has "id" field is primary & auto increastment
}
