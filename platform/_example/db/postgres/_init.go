package main

import (
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service/micro"
)

type Server struct {
	micro.Micro
}

func main() {
	var server Server
	pg_config := service.PostgresConfig{
		Enable: true,
	}
	server.Initial("micro.client-resource.test", pg_config)
}
