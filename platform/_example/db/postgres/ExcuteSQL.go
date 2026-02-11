package main

import (
	"context"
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
	//call Pg Function
	sql := "select * from loadall($1)"
	rows, err := server.Pg.ExcuteSQL(context.Background(), sql, 0)
	fmt.Println(err)
	fmt.Printf("%+v\r\n", rows)
	//call query
	sql = "select * from table where col1=$1 and col2=$2"
	rows, err := server.Pg.ExcuteSQL(context.Background(), sql, 1, 2)
	fmt.Println(err)
	fmt.Printf("%+v\r\n", rows)
}
