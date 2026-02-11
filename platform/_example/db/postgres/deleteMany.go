package main

import (
	"fmt"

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
	where_map := map[string]interface{}{
		"field1": 11,
		"field2": "test15",
	}
	total, err := server.Pg.DeleteMany("test", where_map)
	fmt.Println(err)
	fmt.Println(total)
	//2. use struct
	type Test struct {
		Field1 int    `json:"field1,omitempty"`
		Field2 string `json:"field2,omitempty"`
	}
	where_struct := &Test{
		Field1: 11,
		Field2: "test15",
	}
	total2, err := server.Pg.DeleteMany("test", where_struct)
	fmt.Println(err)
	fmt.Println(total2)
}
