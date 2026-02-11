package grpc

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"os"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/constants"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/jwt"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/grpc-ecosystem/go-grpc-middleware/util/metautils"
	"google.golang.org/grpc/metadata"

	//"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log/metric"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	//"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/config/vault"
	vault_cfg "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/pubsub/config"

	//"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/cache/redis"
	"fmt"
	//"github.com/joho/godotenv"
	"google.golang.org/grpc"
	//e "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/error"
	"os/signal"
	"syscall"

	base "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/func"
	r "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/cache/redis"
	grpc_auth "github.com/grpc-ecosystem/go-grpc-middleware/auth"
	"go.elastic.co/apm/module/apmgrpc/v2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

type GRPCServer struct {
	host          string
	port          string
	port_path_cfg string
	servicename   string
	//key-value store management
	config *vault.Vault
	//grpc server
	service *grpc.Server
	//two_FA_Key  string
	token_authen string //secret key for JWT token
	//two_FA_path_cfg  string
	token_authen_path_cfg string
	//TLS
	tls_cert_path string
	tls_key_path  string
	tls_key       string
	tls_cert      string
	//ACL cache
	acl       map[string]bool
	whitelist []string
	//log config
	log_dest     string
	log_path_cfg string
	//size of message response
	maxMsgSize          int
	maxMsgSize_path_cfg string
	//apm agent only this service
	enable_apm bool
	//
	require_authen bool
	//middleware func
	mdw_funcs []base.MiddlewareFn
	//Redis access token inactive
	RedisToken interface{}
}

/*
Configurations:
 1. ENV
    - MICRO_HOST
    - MICRO_PORT
 2. Vault
    - micro/general/MICRO_PORT: gRPC PORT Listen => default: 30000
    - logger/general/LOG_DEST: Log output destination => local|kafka
    logger/kafka: if log dest is kafka
    - micro/general/AUTHEN_KEY_JWT: serect key for descrypt jwt
    - micro/general/TLS_CERT: TLS certification pem format
    - micro/general/TLS_KEY: TLS private key pem format
    - micro/general/MAX_MESSAGE_SIZE: max size of message
 3. Parameters
    - service name: micro.local.cluster.svc.treehouse.<domain logic>.<service name>
    => service name only: [a..z,-]
    - args[0] map[string]interface{}
    -white_list_method:[]string, no need verify token in grpc middleware
    -enable_apm:true|false
*/
func (grpcSRV *GRPCServer) Initial(service_name string, config *vault.Vault, args ...interface{}) {
	//get ENV
	base.LoadENV()
	//
	log.Initial(service_name)
	//assign Server configuration
	grpcSRV.config = config
	//get config from key-value store
	if grpcSRV.port == "" {
		grpcSRV.port = "30000"
	}
	if grpcSRV.port_path_cfg == "" { //set default port path config in Vault
		grpcSRV.port_path_cfg = "micro/general/MICRO_PORT"
	}
	micro_port_env := grpcSRV.config.ReadVAR(grpcSRV.port_path_cfg)
	if micro_port_env != "" {
		grpcSRV.port = micro_port_env
	}
	//
	if os.Getenv("MICRO_HOST") == "" {
		grpcSRV.host = "0.0.0.0"
	} else {
		grpcSRV.host = os.Getenv("MICRO_HOST")
	}
	if os.Getenv("MICRO_PORT") != "" {
		grpcSRV.port = os.Getenv("MICRO_PORT")
	}
	//set service name
	grpcSRV.servicename = service_name
	//ReInitial Destination for Logger
	grpcSRV.log_dest = "local"
	if grpcSRV.log_path_cfg == "" {
		grpcSRV.log_path_cfg = "logger/general/LOG_DEST"
	}
	if log.LogMode() != 2 { // not in local, local just output log to std
		log_dest := grpcSRV.config.ReadVAR(grpcSRV.log_path_cfg)
		if log_dest == "kafka" {
			grpcSRV.log_dest = "kafka"
			config_map := vault_cfg.GetConfig(grpcSRV.config, "logger/kafka")
			log.SetDestKafka(config_map)
		}
	}
	//maximum message size is Mb
	if grpcSRV.maxMsgSize_path_cfg == "" {
		grpcSRV.maxMsgSize_path_cfg = "micro/general/MAX_MESSAGE_SIZE"
	}
	if grpcSRV.maxMsgSize == 0 {
		m_size_str := grpcSRV.config.ReadVAR(grpcSRV.maxMsgSize_path_cfg)
		if m_size_str != "" {
			m_size := utils.StringToInt(m_size_str)
			if m_size > 0 {
				if grpcSRV.maxMsgSize != 1024*1024*m_size {
					grpcSRV.maxMsgSize = 1024 * 1024 * m_size
				}
			}
		}
	}
	if grpcSRV.maxMsgSize == 0 { //default 100Mb
		grpcSRV.maxMsgSize = 1024 * 1024 * constants.GRPC_MAX_MSG_SIZE
	}

	if grpcSRV.token_authen_path_cfg == "" {
		grpcSRV.token_authen_path_cfg = "micro/general/AUTHEN_KEY_JWT"
	}
	token_authen := grpcSRV.config.ReadVAR(grpcSRV.token_authen_path_cfg)
	if grpcSRV.token_authen != token_authen {
		grpcSRV.token_authen = token_authen
	}
	if grpcSRV.token_authen == "" {
		log.Error("JWT token is empty, maybe can not connect to Vault server, force restart", "INIT_SERVER")
		panic("JWT token is empty, maybe can not connect to Vault server, force restart")
	}
	//TLS
	if grpcSRV.tls_cert_path == "" {
		grpcSRV.tls_cert_path = "micro/general/TLS_CERT"
	}
	if grpcSRV.tls_key_path == "" {
		grpcSRV.tls_key_path = "micro/general/TLS_KEY"
	}
	tls_cert := grpcSRV.config.ReadVAR(grpcSRV.tls_cert_path)
	if grpcSRV.tls_cert != tls_cert {
		grpcSRV.tls_cert = tls_cert
	}
	tls_key := grpcSRV.config.ReadVAR(grpcSRV.tls_key_path)
	if grpcSRV.tls_key != tls_key {
		grpcSRV.tls_key = tls_key
	}
	//
	var cfg map[string]interface{}
	if len(args) > 0 {
		var err error
		cfg, err = utils.ItoDictionary(args[0])
		if err != nil {
			log.Warn(err.Error(), "CONVERT_INTERFACE_MAP")
		}
	}
	//whitelist init
	if cfg != nil {
		//white list method
		if cfg["white_list_method"] != nil {
			arr, err := utils.ItoSliceString(cfg["white_list_method"])
			if err != nil {
				log.ErrorF("white_list_method not is array string, "+err.Error(), "InitgRPC", args)
			}
			grpcSRV.whitelist = arr
		}
		if cfg["enable_apm"] != nil {
			grpcSRV.enable_apm, _ = utils.ItoBool(cfg["enable_apm"])
		}
		if cfg["require_authen"] != nil {
			grpcSRV.require_authen, _ = utils.ItoBool(cfg["require_authen"])
		}

	}
	//SSO client init
	if grpcSRV.require_authen {
		if cfg["redis_token"] != nil {
			grpcSRV.RedisToken = cfg["redis_token"]
		}
	}
	//if tls cert/key empty, tls_cfg will be nil, then grpc not init TLS
	tls_cfg, err := grpcSRV.LoadTLSCredentials()
	if err != nil {
		log.ErrorF("LoadTLSCredentials: "+err.Error(), "LoadTLSCredentials")
	}
	//
	var (
		chainInterceptor []grpc.UnaryServerInterceptor
	)
	if grpcSRV.enable_apm {
		chainInterceptor = append(chainInterceptor, apmgrpc.NewUnaryServerInterceptor(apmgrpc.WithRecovery()))
	}

	chainInterceptor = append(chainInterceptor, grpc_auth.UnaryServerInterceptor(grpcSRV.authFunc))
	//
	grpcSRV.service = grpc.NewServer(
		grpc.Creds(tls_cfg),
		grpc.MaxRecvMsgSize(grpcSRV.maxMsgSize),
		grpc.MaxSendMsgSize(grpcSRV.maxMsgSize),
		//middleware verify authen
		grpc.ChainUnaryInterceptor(chainInterceptor...),
		//APM
		//grpc.UnaryInterceptor(apm_grpc),
	)
	//
}

/*
Start gRPC server with IP:Port from Initial step
*/
func (grpcSRV *GRPCServer) Start() {
	//check server
	if grpcSRV.host == "" || grpcSRV.port == "" {
		log.Error("Please Initial before make new server")
		os.Exit(0)
	}
	errs_chan := make(chan error)
	stop_chan := make(chan os.Signal)
	// bind OS events to the signal channel
	signal.Notify(stop_chan, syscall.SIGTERM, syscall.SIGINT)
	//
	go grpcSRV.listen(errs_chan)
	// block until either OS signal, or server fatal error
	select {
	//any error from grpc server
	case err := <-errs_chan:
		log.Error(err.Error(), "gRPC")
	//stop by ctrl+c, signterm
	case <-stop_chan:
	}
	log.Warn("Service shutting down", "gRPC")
	grpcSRV.service.GracefulStop()
	log.Warn("Service was stoped", "gRPC")
}
func (grpcSRV *GRPCServer) listen(errs chan<- error) {
	//
	grpcAddr := net.JoinHostPort(grpcSRV.host, grpcSRV.port)
	listener, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		log.ErrorF(err.Error())
	}
	//
	log.Info(fmt.Sprintf("gRPC service started: %s - %s", grpcSRV.servicename, grpcAddr))
	//
	//healthgrpc.RegisterHealthSever(server, hs)
	//reflection.Register(server)
	errs <- grpcSRV.service.Serve(listener)
}
func (grpcSRV *GRPCServer) GetService() *grpc.Server {
	return grpcSRV.service
}
func (grpcSRV *GRPCServer) GetConfig() *vault.Vault {

	return grpcSRV.config
}
func (grpcSRV *GRPCServer) SetTokenKey(key string) {
	grpcSRV.token_authen = key
}
func (grpcSRV *GRPCServer) SetTokenPath(path string) {
	grpcSRV.token_authen_path_cfg = path
}
func (grpcSRV *GRPCServer) SetgRPCPort(port string) {
	grpcSRV.port = port
}
func (grpcSRV *GRPCServer) SetgRPCPortPath(port_path_cfg string) {
	grpcSRV.port_path_cfg = port_path_cfg
}
func (grpcSRV *GRPCServer) SetLogDest(log_dest string) {
	grpcSRV.log_dest = log_dest
}
func (grpcSRV *GRPCServer) SetLogPathCfg(log_path_cfg string) {
	grpcSRV.log_path_cfg = log_path_cfg
}
func (grpcSRV *GRPCServer) SetMaxMsgSize(s int) {
	grpcSRV.maxMsgSize = s * 1024 * 1024
}
func (grpcSRV *GRPCServer) GetTokenSecretKey() string {
	return grpcSRV.token_authen
}
func (grpcSRV *GRPCServer) authFunc(ctx context.Context) (context.Context, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	//ignore check token
	if !grpcSRV.require_authen {
		if os.Getenv("IGNORE_TOKEN") == "" || os.Getenv("IGNORE_TOKEN") == "true" || os.Getenv("IGNORE_TOKEN") == "0" {
			//run middleware func
			err := grpcSRV.runMiddlewareFunc()
			//
			return ctx, err
		}
	}

	//
	//verify permision base on service name + method name
	method_route, res := grpc.Method(ctx)
	//fmt.Println("gRPC Route: ",method_route)
	if !res {
		return nil, errors.New("_ACL_ACCESS_DENY_")
	}
	if method_route == "" {
		return nil, errors.New("_ACL_METHOD_EMPTY_")
	}
	//ignore check token if method in whitelist
	if utils.Contains(grpcSRV.whitelist, method_route) {
		//run middleware func
		err := grpcSRV.runMiddlewareFunc()
		//
		return ctx, err
	}
	/*
		arr:=utils.Explode(method_route,"/")
		if len(arr)!=2{
			return nil,errors.New("_ACL_METHOD_INVALID_")
		}
		method:=arr[2]
		//whitelist ACL: servicename_method
		acl_key_all:=grpcSRV.servicename+"_"+method
		if utils.MapB_contains(grpcSRV.acl,acl_key_all){
			return ctx,nil
		}else{
			check, err := grpcSRV.Redis.Exists(acl_key_all)
			if err!=nil{
				return ctx,errors.New("_REDIS_ERROR_CANNOT_VERIFY_ACL_")
			}
			if check{
				grpcSRV.acl[acl_key_all]=true//store cache
				return ctx,nil
			}
		}
	*/
	//jwt from http header
	var err error
	token := ""
	access_key := ""
	if ok {
		//jwt
		if md["authorization"] != nil {
			arr, err := utils.ItoSlice(md["authorization"])
			if err == nil {
				if len(arr) > 0 {
					arr1 := utils.Explode(utils.ItoString(arr[0]), " ")
					if len(arr1) > 1 { //need 2 element: "beear token"
						token = arr1[1]
					}
				}
			}
		}
		//access key
		if md["access_key"] != nil || md["ACCESS_KEY"] != nil {
			key := utils.ItoString(md["access_key"])
			if key == "" {
				key = utils.ItoString(md["ACCESS_KEY"])
			}
			if key != "" {
				access_key = key
			}
		}
	}
	if token == "" {
		//jwt from grpc client
		log.Error("access token empty", "ACCESS_TOKEN", md["authorization"])
		token, err = grpc_auth.AuthFromMD(ctx, "bearer")
		//fmt.Println(token)
		if token == "" && access_key == "" {
			return nil, status.Error(codes.Unauthenticated, "_UNAUTHENTICATED_")
		}
	}
	if token != "" { //jwt authen
		claims, err_v := jwt.VerifyJWTToken(grpcSRV.token_authen, token)
		if err_v != nil {
			log.Error("access token error by VerifyJWTToken: "+err_v.Msg(), "ACCESS_TOKEN", token)
			return nil, status.Error(codes.Unauthenticated, "_UNAUTHENTICATED_")
			//return nil, errors.New(err_v.Msg())
		}
		if ok {
			if len(md.Get("userid")) == 0 {
				ctx = metadata.AppendToOutgoingContext(ctx, "userid", claims.UserID)
			}
			if len(md.Get("roleid")) == 0 {
				ctx = metadata.AppendToOutgoingContext(ctx, "roleid", claims.RoleID)
			}
			if len(md.Get("sessionid")) == 0 {
				ctx = metadata.AppendToOutgoingContext(ctx, "sessionid", claims.SessionID)
			}
		}
		if grpcSRV.require_authen && grpcSRV.RedisToken != nil { //verify token
			if utils.GetType(grpcSRV.RedisToken) == "RedisHelper" {
				rd, ok := grpcSRV.RedisToken.(*r.RedisHelper)
				if ok {
					exist_inactive_token, _ := rd.Exists(token)
					if exist_inactive_token {
						log.Error("access token error by Redis", "ACCESS_TOKEN", token)
						return nil, status.Error(codes.Unauthenticated, "_UNAUTHENTICATED_")
					}
				}
			} else {
				rd, ok := grpcSRV.RedisToken.(*r.ClusterRedisHelper)
				if ok {
					exist_inactive_token, _ := rd.Exists(token)
					if exist_inactive_token {
						log.Error("access token error by RedisCluster", "ACCESS_TOKEN", token)
						return nil, status.Error(codes.Unauthenticated, "_UNAUTHENTICATED_")
					}
				}
			}
		}
	}

	//fmt.Println(method)
	//check acl from cache
	/*
		acl_key:=grpcSRV.servicename+"_"+method+"_"+utils.ItoString(claims.RoleID)
		if !utils.MapB_contains(grpcSRV.acl,acl_key){//not exist, check from redis
			check, err := grpcSRV.Redis.Exists(acl_key)
			if err!=nil{
				return ctx,errors.New("_ACL_REDIS_ERROR_CANNOT_VERIFY_")
			}
			if !check{
				return ctx,errors.New("_ACL_ACCESS_DENY_")
			}else{
				grpcSRV.acl[acl_key]=true//store cache
			}
		}
	*/
	//grpc_ctxtags.Extract(ctx).Set("auth.sub", userClaimFromToken(tokenInfo))
	// WARNING: in production define your own type to avoid context collisions
	//newCtx := context.WithValue(ctx, "tokenInfo", tokenInfo)
	//return newCtx, nil*/
	//run middleware func
	err = grpcSRV.runMiddlewareFunc()
	//
	return ctx, err
}

func (grpcSRV *GRPCServer) LoadTLSCredentials() (credentials.TransportCredentials, error) {
	// Load server's certificate and private key
	if grpcSRV.tls_cert == "" || grpcSRV.tls_key == "" {
		return nil, nil
	}

	serverCert, err := tls.X509KeyPair([]byte(grpcSRV.tls_cert), []byte(grpcSRV.tls_key))
	if err != nil {
		return nil, err
	}
	// Create the credentials and return it
	config := &tls.Config{
		Certificates: []tls.Certificate{serverCert},
		ClientAuth:   tls.NoClientCert,
	}
	return credentials.NewTLS(config), nil
}
func (grpcSRV *GRPCServer) AddMiddlewareFunc(f base.MiddlewareFn) {
	grpcSRV.mdw_funcs = append(grpcSRV.mdw_funcs, f)
}
func (grpcSRV *GRPCServer) runMiddlewareFunc() error {
	for _, f := range grpcSRV.mdw_funcs {
		err := f()
		if err != nil {
			return err
		}
	}
	return nil
}
func CtxWithToken(ctx context.Context, token string, args ...string) context.Context {
	/*user_id:=""
	role_id:=0
	if len(args)>0{//serect key
		claims,err:=jwt.VerifyJWTToken(args[0],token)
		if err==nil{
			user_id=claims.UserID
			role_id=claims.RoleID
		}
	}*/
	md := metadata.Pairs(
		"authorization", fmt.Sprintf("%s %v", "bearer", token),
		//"user_id",user_id,
		//"role_id",utils.IntToS(role_id),
	)
	nCtx := metautils.NiceMD(md).ToOutgoing(ctx)
	return nCtx
}
func FowardCtx(ctx context.Context) context.Context {
	token, err := grpc_auth.AuthFromMD(ctx, "bearer")
	if err != nil {
		token = ""
	}
	return CtxWithToken(ctx, token)
}

//gen cert,key link: https://www.samltool.com/self_signed_certs.php
