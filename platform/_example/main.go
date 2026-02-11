package main

import (
	"context"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/demo/greetpb"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service/micro"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
)

type Server struct {
	micro.Micro
}

func main() {
	var micro Server
	arg := utils.Dictionary()
	arg["white_list_method"] = []string{}
	micro.Initial("micro.local.cluster.svc.treehouse.test", arg)
	//
	//micro.InitialMicroClient(remote_services,true)
	//
	greetpb.RegisterGreetServiceServer(micro.GetService(), &micro)
	micro.Start()
}

func (sv *Server) Greet(ctx context.Context, in *greetpb.GreetRequest) (*greetpb.GreetResponse, error) {
	/*
		transform.PBToQueryBuilder(nil)
		//push event
		event:=ev.Event{
			EventName:"EventTest",
			EventData:"Event data test",
		}
		err:=sv.PushEvent(event)
		if err!=nil{
			log.Error(err.Msg(),err.Key())
			return nil,errors.New(err.Msg())
		}
		c:=Collection1{
			Data:"data test",
			Key: "key test",
		}
		sv.Mgo.Cols["collection1"].Create(nil,c)
		/*if err!=nil {
			log.Error(err.Msg(),err.Key())
			return nil,errors.New(err.Msg())
		}*/
	result := "Hello"
	//
	res := greetpb.GreetResponse{
		Result: result,
	}
	return &res, nil
}
