package client

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/constants"
	e "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/error"
	micropb "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/pb/micro"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils/transform"
	"github.com/google/uuid"
	"golang.org/x/net/idna"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	structpb "google.golang.org/protobuf/types/known/structpb"
)

// Client object
type GenericGRPCClient struct {
	Id string
	//key-value store management
	//Config *vault.Vault
	Remote_service_address string
	Service                micropb.GenericGRPCServiceClient
}

/*
/*
args[0]= cfg map[string]interface{}
cfg map[string]interface{}
-[max_timeout] int (minutes)
-[max_msg_size] int (Mb)
-[tls] credentials.TransportCredentials
*/
func (c *GenericGRPCClient) GenericCallService(ctx context.Context, method string, data map[string]interface{}, args ...interface{}) (*micropb.GenericGRPCResponse, *e.Error) {
	var cfg map[string]interface{}
	var tls credentials.TransportCredentials
	time_out_cfg := constants.GRPC_MAX_TIMEOUT      //mins
	max_msg_size_cfg := constants.GRPC_MAX_MSG_SIZE //mb
	if len(args) > 0 {
		var err error
		cfg, err = utils.ItoDictionary(args[0])
		if err != nil {
			log.Warn(err.Error(), "CONVERT_INTERFACE_MAP")
		}
	}
	if cfg != nil {
		if val, ok := cfg["max_timeout"]; ok {
			time_out_cfg = utils.ItoInt(val)
			if time_out_cfg <= 0 {
				time_out_cfg = constants.GRPC_MAX_TIMEOUT
			}
		}
		if val, ok := cfg["max_msg_size"]; ok {
			max_msg_size_cfg = utils.ItoInt(val)
			if max_msg_size_cfg <= 0 {
				max_msg_size_cfg = constants.GRPC_MAX_MSG_SIZE
			}
		}
		if val, ok := cfg["tls"]; ok {
			tls_c, ok := val.(credentials.TransportCredentials)
			if ok {
				tls = tls_c
			}
		}
	}
	//
	if method == "" {
		return nil, e.New("Service Method is empty", "GenericGRPC_CLIENT", "GenericCallService")
	}
	if data == nil {
		return nil, e.New("Request parameter is empty", "GenericGRPC_CLIENT", "GenericCallService")
	}
	s, err := transform.MapToPBStruct(data)
	if err != nil {
		return nil, e.New(fmt.Sprintf("%s %s", "Convert Request parameter to Protobuf Struct error: ", err.Error()), "GenericCallService")
	}
	//create request parameter
	req := &micropb.GenericGRPCRequest{
		MethodName: method,
		Data:       s,
	}
	//if client not implement connection before then create connection
	maxMsgSize := 1024 * 1024 * max_msg_size_cfg
	//
	if c.Service == nil {
		transportOption := grpc.WithInsecure()
		ctx, _ := context.WithTimeout(context.Background(), time.Duration(constants.GRPC_MAX_TIMEOUT)*60*time.Second)
		conn, err := grpc.DialContext(ctx, c.Remote_service_address,
			grpc.WithTransportCredentials(tls),
			grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxMsgSize),
				grpc.MaxCallSendMsgSize(maxMsgSize)),
			grpc.WithUnaryInterceptor(TimeoutInterceptor(time.Duration(time_out_cfg)*60*time.Second)),
			transportOption,
		)
		//transportOption,grpc.WithKeepaliveParams(kacp))
		if err != nil {
			return nil, e.NewErr(err, "GenericGRPC_CLIENT")
		}
		c.Service = micropb.NewGenericGRPCServiceClient(conn)
	}
	//
	maxSizeOption := grpc.MaxCallRecvMsgSize(maxMsgSize)
	//
	resp, err := c.Service.Handler(ctx, req, maxSizeOption)
	if err != nil {
		return nil, e.NewErr(err, "REQUEST_SERVICE")
	}
	return resp, nil
}

// NewClient returns a new client with a connection to remote service
/*
args[0]= cfg map[string]interface{}
cfg map[string]interface{}
-[max_timeout] int (minutes)
-[max_msg_size] int (Mb)
-[tls] credentials.TransportCredentials
*/
func NewGenericGRPCClient(grpc_server_address string, args ...interface{}) (*GenericGRPCClient, *e.Error) {
	var cfg map[string]interface{}
	var tls credentials.TransportCredentials
	time_out_cfg := constants.GRPC_MAX_TIMEOUT      //mins
	max_msg_size_cfg := constants.GRPC_MAX_MSG_SIZE //mb
	if len(args) > 0 {
		var err error
		cfg, err = utils.ItoDictionary(args[0])
		if err != nil {
			log.Warn(err.Error(), "CONVERT_INTERFACE_MAP")
		}
	}
	if cfg != nil {
		if val, ok := cfg["max_timeout"]; ok {
			time_out_cfg = utils.ItoInt(val)
			if time_out_cfg <= 0 {
				time_out_cfg = constants.GRPC_MAX_TIMEOUT
			}
		}
		if val, ok := cfg["max_msg_size"]; ok {
			max_msg_size_cfg = utils.ItoInt(val)
			if max_msg_size_cfg <= 0 {
				max_msg_size_cfg = constants.GRPC_MAX_MSG_SIZE
			}
		}
		if val, ok := cfg["tls"]; ok {
			tls_c, ok := val.(credentials.TransportCredentials)
			if ok {
				tls = tls_c
			}
		}
	}
	if grpc_server_address == "" {
		return nil, e.New("RPC Server Address is empty", "GenericGRPC")
	}
	if IsServiceName(grpc_server_address) {
		grpc_server_address = GetEndpoint(grpc_server_address)
	}
	arr := utils.Explode(grpc_server_address, ":")
	if len(arr) == 1 {
		grpc_server_address = fmt.Sprintf("%s:%s", grpc_server_address, "30000")
	}
	//
	transportOption := NewDialOption()
	maxMsgSize := 1024 * 1024 * max_msg_size_cfg //mb
	//timout 30mins
	ctx, _ := context.WithTimeout(context.Background(), time.Duration(constants.GRPC_MAX_TIMEOUT)*60*time.Second)
	conn, err := grpc.DialContext(ctx, grpc_server_address,
		grpc.WithTransportCredentials(tls),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxMsgSize),
			grpc.MaxCallSendMsgSize(maxMsgSize)), transportOption)
	if err != nil {
		return nil, e.NewErr(err, "MICRO_CLIENT")
	}
	//
	service := micropb.NewGenericGRPCServiceClient(conn)
	return &GenericGRPCClient{
		Id:                     uuid.New().String(),
		Remote_service_address: grpc_server_address,
		Service:                service,
	}, nil
}

// NewClient without connection
func NewGenericGRPCClientWithoutConnection(grpc_server_address string) (*GenericGRPCClient, *e.Error) {
	if grpc_server_address == "" {
		return nil, e.New("RPC Server Address is empty", "MICRO_CLIENT")
	}
	if IsServiceName(grpc_server_address) {
		grpc_server_address = GetEndpoint(grpc_server_address)
	}
	arr := utils.Explode(grpc_server_address, ":")
	if len(arr) == 1 {
		grpc_server_address = fmt.Sprintf("%s:%s", grpc_server_address, "30000")
	}
	return &GenericGRPCClient{
		Id:                     uuid.New().String(),
		Remote_service_address: grpc_server_address,
	}, nil
}

//input: micro.refdb.protocol-data-ref-service => follow Vault: micro/refdb/protocol-data-ref-service
//output: protocol-data-ref-service.refdb.svc.<cluster>
/*func GetEndpoint(service_name string) string{
	if IsServiceName(service_name){
		service_name=strings.ReplaceAll(service_name,".micro","")
		arr := utils.Explode(service_name, ".")
		service_name_without_env := arr[0 : len(arr)-1]
		return strings.Join(arr,"--")+"."+os.Getenv("NAMESPACE")+".svc."+os.Getenv("CLUSTER")
	}
	return ""
}
*/
func GetEndpoint(service_name string) string {
	env := os.Getenv("CLUSTER")
	if env == "" {
		return ""
	}
	if IsServiceName(service_name) {
		//service_name=strings.ReplaceAll(service_name,"services.","")
		arr := utils.Explode(service_name, ".")
		arr = utils.ReverseStringArray(arr)
		if len(arr) == 2 {
			return strings.Join(arr, ".") + ".svc." + env
		} else if len(arr) > 2 {
			prefix := arr[0 : len(arr)-2]
			suffix := arr[len(arr)-2 : len(arr)]
			//fmt.Println("prefix",prefix)
			//fmt.Println("sufix",sufix)
			return strings.Join(prefix, "--") + "--" + strings.Join(suffix, ".") + ".svc." + env
		}

	} else {
		service_name = strings.ReplaceAll(service_name, "@", "")
	}
	return service_name
}

func IsServiceName(endpoint string) bool {
	if len(endpoint) > 64 {
		panic("Service name is too long")
	}
	_, err := idna.Lookup.ToASCII(endpoint)
	if err != nil {
		return false
	}
	return true
}

func RaiseError(msg string, args ...string) *micropb.GenericGRPCResponse {
	key := ""
	if len(args) > 0 {
		key = args[0]
	}
	return &micropb.GenericGRPCResponse{
		Code:   1,
		Msg:    msg,
		MsgKey: key,
		Total:  0,
		Data:   nil,
	}
}

// msg: message success
// args[0]: data interface
// args[1]: total int64
// args[2]: key_msg string
func RaiseSuccess(msg string, args ...interface{}) *micropb.GenericGRPCResponse {
	total := int64(0)
	key := ""
	var data *structpb.Struct
	if len(args) > 0 {
		m := map[string]interface{}{
			"data": args[0],
		}
		res, _ := transform.IToPBStruct(m)
		data = res
	}

	if len(args) > 1 {
		total = utils.ItoInt64(args[1])
	}
	if len(args) > 2 {
		key = utils.ItoString(args[2])
	}
	return &micropb.GenericGRPCResponse{
		Code:   0,
		Msg:    msg,
		MsgKey: key,
		Total:  total,
		Data:   data,
	}
}
func NewDialOption() grpc.DialOption {
	return grpc.WithInsecure()
}
