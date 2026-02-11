package main

import (
	"context"
	"fmt"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/demo/greetpb"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service/micro"
	client_grpc "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service/micro/grpc/client"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
)

type Server struct {
	micro.Micro
}

func main() {
	var micro Server
	arg := utils.Dictionary()
	arg["white_list_method"] = []string{}
	micro.Initial("micro.local.cluster.svc.treehouse.demo", arg)

	conn, err := client_grpc.NewGRPCClientConn("127.0.0.1:30000")
	if err != nil {
		panic(err)
	}

	client := greetpb.NewGreetServiceClient(conn)
	resp, err := client.Greet(context.TODO(), &greetpb.GreetRequest{})
	fmt.Println(resp, err)
	micro.Start()
}
