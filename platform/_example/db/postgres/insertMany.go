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
	row_map1 := map[string]interface{}{
		"time":   time.Now().UTC(),
		"field1": 10,
		"field2": "test10",
		"v2":     false,
	}
	row_map2 := map[string]interface{}{
		"time":   time.Now().UTC(),
		"field1": 11,
		"field2": "test11",
		"v2":     true,
	}
	var rows []map[string]interface{}
	rows = append(rows, row_map1)
	rows = append(rows, row_map2)
	total, err := server.Pg.InserMany("test", rows_map)
	fmt.Println(err)   // err !=nil then no any row was inserted
	fmt.Println(total) //total row was inserted succesful
	//2. use struct
	type Test struct {
		Time   *time.Time `json:"time,omitempty"`
		Field1 int        `json:"field1,omitempty"`
		Field2 string     `json:"field2,omitempty"`
		V2     bool       `json:"v2,omitempty"`
	}
	row_struct1 := &Test{
		Time:   time.Now().UTC(),
		Field1: 11,
		Field2: "test11",
		V2:     true,
	}
	row_struct2 := &Test{
		Time:   time.Now().UTC(),
		Field1: 13,
		Field2: "test13",
		V2:     true,
	}
	var rows []*Test
	rows = append(rows, row_struct1)
	rows = append(rows, row_struct2)
	total, err := server.Pg.InsertMany("test", rows)
	fmt.Println(err)
	fmt.Println(total)
}
