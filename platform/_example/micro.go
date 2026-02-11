package main

import (
	ev "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/event"
	_ "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/response"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/greetpb"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service/grpc"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service/micro"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils/transform"

	//dt "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils/datetime"
	"context"
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

type Server struct {
	micro.Micro
}
type Collection1 struct {
	ID          *primitive.ObjectID `json:"_id,omitempty" bson:"_id,omitempty"`
	CreatedTime *time.Time          `json:"created_time,omitempty" bson:"created_time,omitempty"`
	UpdatedTime *time.Time          `json:"updated_time,omitempty" bson:"updated_time,omitempty"`

	Data interface{} `json:"data,omitempty" bson:"data,omitempty"`
	Key  interface{} `json:"key,omitempty" bson:"key,omitempty"`
}

func main() {
	//dt.TimeStampZeroHMS(time.Now().Unix())
	var grpc grpc.GRPCServer
	var micro Server
	grpc.Initial("micro.local.cluster.svc.treehouse.test")
	//models definition
	models := utils.Dictionary()
	models["collection1"] = &Collection1{}
	//client
	remote_services := utils.DictionaryString()
	remote_services["dms.hdb"] = "10.148.0.61:30000"
	//
	micro.Initial(grpc.GetConfig(), nil, false)
	//
	micro.InitialMicroClient(remote_services, true)
	//
	greetpb.RegisterGreetServiceServer(grpc.GetService(), &micro)
	grpc.Start()
}

func (sv *Server) Greet(ctx context.Context, in *greetpb.GreetRequest) (*greetpb.GreetResponse, error) {
	transform.PBToQueryBuilder(nil)
	//push event
	event := ev.Event{
		EventName: "EventTest",
		EventData: "Event data test",
	}
	err := sv.PushEvent(event)
	if err != nil {
		log.Error(err.Msg(), err.Key())
		return nil, errors.New(err.Msg())
	}
	c := Collection1{
		Data: "data test",
		Key:  "key test",
	}
	sv.Mgo.Cols["collection1"].Create(nil, c)
	/*if err!=nil {
		log.Error(err.Msg(),err.Key())
		return nil,errors.New(err.Msg())
	}*/
	result := "Hello" + in.GetGreeting().GetFirstName()
	//
	res := greetpb.GreetResponse{
		Result: result,
	}
	return &res, nil
}
