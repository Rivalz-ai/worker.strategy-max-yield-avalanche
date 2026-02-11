package httpserver

import (
	"context"
	//"errors"
	"os"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/gin-gonic/gin"
	"go.elastic.co/apm/module/apmgin/v2"

	//"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log/metric"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	//"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	"crypto/tls"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/config/vault"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/jwt"
	vault_cfg "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/pubsub/config"

	//"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/cache/redis"
	"fmt"
	//"github.com/joho/godotenv"
	//e "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/error"
	"net/http"
	"os/signal"
	"strings"
	"syscall"
	"time"

	base "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/func"
)

type HTTPServer struct {
	host          string
	port          string
	port_path_cfg string
	servicename   string
	//key-value store management
	config *vault.Vault
	//http server
	Gin *gin.Engine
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
	mdw_funcs []gin.HandlerFunc
	//Redis access token inactive
	RedisToken interface{}
	//

}

/*
Configurations:
 1. ENV
    - MICRO_HOST
    - MICRO_PORT
 2. Vault
    - http/config/MICRO_PORT: gRPC PORT Listen => default: 30000
    - logger/general/LOG_DEST: Log output destination => local|kafka
    logger/kafka: if log dest is kafka
    - http/config/AUTHEN_KEY_JWT: serect key for descrypt jwt
    - http/config/TLS_CERT: TLS certification pem format
    - http/config/TLS_KEY: TLS private key pem format
    - http/config/MAX_MESSAGE_SIZE: max size of message
 3. Parameters
    - service name: micro.local.cluster.svc.treehouse.<domain logic>.<service name>
    => service name only: [a..z,-]
    - args[0] map[string]interface{}
    -white_list_method:[]string, no need verify token in grpc middleware
    -enable_apm:true|false
*/
func (httpSRV *HTTPServer) Initial(service_name string, config *vault.Vault, args ...interface{}) {
	//get ENV
	base.LoadENV()
	//
	log.Initial(service_name)
	//assign Server configuration
	httpSRV.config = config
	//get config from key-value store
	if httpSRV.port == "" {
		httpSRV.port = "30000"
	}
	if httpSRV.port_path_cfg == "" { //set default port path config in Vault
		httpSRV.port_path_cfg = "http/config/MICRO_PORT"
	}
	http_port_env := httpSRV.config.ReadVAR(httpSRV.port_path_cfg)
	if http_port_env != "" {
		httpSRV.port = http_port_env
	}
	//
	if os.Getenv("MICRO_HOST") == "" {
		httpSRV.host = "0.0.0.0"
	} else {
		httpSRV.host = os.Getenv("MICRO_HOST")
	}
	if os.Getenv("MICRO_PORT") != "" {
		httpSRV.port = os.Getenv("MICRO_PORT")
	}
	//set service name
	httpSRV.servicename = service_name
	//ReInitial Destination for Logger
	httpSRV.log_dest = "local"
	if httpSRV.log_path_cfg == "" {
		httpSRV.log_path_cfg = "logger/general/LOG_DEST"
	}
	if log.LogMode() != 2 { // not in local, local just output log to std
		log_dest := httpSRV.config.ReadVAR(httpSRV.log_path_cfg)
		if log_dest == "kafka" {
			httpSRV.log_dest = "kafka"
			config_map := vault_cfg.GetConfig(httpSRV.config, "logger/kafka")
			log.SetDestKafka(config_map)
		}
	}

	if httpSRV.token_authen_path_cfg == "" {
		httpSRV.token_authen_path_cfg = "http/config/AUTHEN_KEY_JWT"
	}
	token_authen := httpSRV.config.ReadVAR(httpSRV.token_authen_path_cfg)
	if httpSRV.token_authen != token_authen {
		httpSRV.token_authen = token_authen
	}
	if httpSRV.token_authen == "" {
		log.Error("JWT token is empty, maybe can not connect to Vault server, force restart", "INIT_SERVER")
		panic("JWT token is empty, maybe can not connect to Vault server, force restart")
	}
	//TLS
	if httpSRV.tls_cert_path == "" {
		httpSRV.tls_cert_path = "http/config/TLS_CERT"
	}
	if httpSRV.tls_key_path == "" {
		httpSRV.tls_key_path = "http/config/TLS_KEY"
	}
	tls_cert := httpSRV.config.ReadVAR(httpSRV.tls_cert_path)
	if httpSRV.tls_cert != tls_cert {
		httpSRV.tls_cert = tls_cert
	}
	tls_key := httpSRV.config.ReadVAR(httpSRV.tls_key_path)
	if httpSRV.tls_key != tls_key {
		httpSRV.tls_key = tls_key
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
			httpSRV.whitelist = arr
		}
		if cfg["enable_apm"] != nil {
			httpSRV.enable_apm, _ = utils.ItoBool(cfg["enable_apm"])
		}
		if cfg["require_authen"] != nil {
			httpSRV.require_authen, _ = utils.ItoBool(cfg["require_authen"])
		}

	}
	//SSO client init
	if httpSRV.require_authen {
		if cfg["redis_token"] != nil {
			httpSRV.RedisToken = cfg["redis_token"]
		}
	}

	//set gin mode
	if os.Getenv("ENV") != "local" {
		gin.SetMode(gin.ReleaseMode)
	} else {
		gin.SetMode(gin.DebugMode)
	}
	//new gin
	httpSRV.Gin = gin.Default()
	//allow CORS
	httpSRV.Gin.Use(CORSMiddleware())

	//execute middleware funcs
	httpSRV.runMiddlewareFunc()
	//init apm
	if httpSRV.enable_apm {
		httpSRV.Gin.Use(apmgin.Middleware(httpSRV.Gin))
	}
}

func (httpSRV *HTTPServer) runMiddlewareFunc() {
	for _, middleware := range httpSRV.mdw_funcs {
		httpSRV.Gin.Use(middleware)
	}
}
func CORSMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Writer.Header().Set("Content-Type", "application/json")
		c.Writer.Header().Set("Access-Control-Allow-Origin", "*")
		c.Writer.Header().Set("Access-Control-Max-Age", "86400")
		c.Writer.Header().Set("Access-Control-Allow-Methods", "POST, GET, OPTIONS, PUT, DELETE, UPDATE")
		c.Writer.Header().Set("Access-Control-Allow-Headers", "Content-Type, Content-Length, Accept-Encoding, X-CSRF-Token, Authorization, X-Max")
		c.Writer.Header().Set("Access-Control-Allow-Credentials", "false")
		if c.Request.Method == "OPTIONS" {
			c.AbortWithStatus(204)
		} else {
			c.Next()
		}
	}
}

/*
Start http server with IP:Port from Initial step
*/
func (httpSRV *HTTPServer) Start() {
	//check server
	if httpSRV.port == "" {
		log.Error("Please Initial before make new server")
		os.Exit(0)
	}
	//try to load SSL certificate
	x509, err := httpSRV.LoadTLSCredentials()
	if err != nil {
		log.ErrorF("Load TLS credentials: "+err.Error(), "START_SERVER")
	}
	srv := &http.Server{
		Addr:    ":" + httpSRV.port,
		Handler: httpSRV.Gin.Handler(),
		TLSConfig: &tls.Config{
			Certificates: []tls.Certificate{x509},
		},
	}

	go func() {
		// service connections
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			fmt.Println("Server listen: ", err.Error())
			log.ErrorF("Server listen: "+err.Error(), "SHUTDOWN_SERVER")
		}
	}()
	fmt.Println("Server started at: ", httpSRV.host+":"+httpSRV.port)
	// Wait for interrupt signal to gracefully shutdown the server with
	// a timeout of 5 seconds.
	quit := make(chan os.Signal, 1)
	// kill (no param) default send syscall.SIGTERM
	// kill -2 is syscall.SIGINT
	// kill -9 is syscall. SIGKILL but can"t be catch, so don't need add it
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	log.Info("Server Shutting down...", "SHUTDOWN_SERVER")
	fmt.Println("Server Shutting down...")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		fmt.Println("Shutdown Server: ", err)
		log.ErrorF("Server Shutdown: "+err.Error(), "SHUTDOWN_SERVER")
	}
	// catching ctx.Done(). timeout of 5 seconds.
	select {
	case <-ctx.Done():
		log.Info("Server shutdown by timeout of 5 seconds.", "SHUTDOWN_SERVER")
		fmt.Println("Server shutdown by timeout of 5 seconds.")
	}
	fmt.Println("Server exiting")
}

func (httpSRV *HTTPServer) GetService() *gin.Engine {
	return httpSRV.Gin
}
func (httpSRV *HTTPServer) GetConfig() *vault.Vault {

	return httpSRV.config
}
func (httpSRV *HTTPServer) SetTokenKey(key string) {
	httpSRV.token_authen = key
}
func (httpSRV *HTTPServer) SetTokenPath(path string) {
	httpSRV.token_authen_path_cfg = path
}
func (httpSRV *HTTPServer) SetHTTPPort(port string) {
	httpSRV.port = port
}
func (httpSRV *HTTPServer) SetHTTPPortPath(port_path_cfg string) {
	httpSRV.port_path_cfg = port_path_cfg
}
func (httpSRV *HTTPServer) SetLogDest(log_dest string) {
	httpSRV.log_dest = log_dest
}
func (httpSRV *HTTPServer) SetLogPathCfg(log_path_cfg string) {
	httpSRV.log_path_cfg = log_path_cfg
}
func (httpSRV *HTTPServer) GetTokenSecretKey() string {
	return httpSRV.token_authen
}
func (httpSRV *HTTPServer) LoadTLSCredentials() (tls.Certificate, error) {
	// Load server's certificate and private key
	if httpSRV.tls_cert == "" || httpSRV.tls_key == "" {
		return tls.Certificate{}, nil
	}

	x509, err := tls.LoadX509KeyPair(httpSRV.tls_cert, httpSRV.tls_key)
	if err != nil {
		return tls.Certificate{}, err
	}
	return x509, nil
}
func (httpSRV *HTTPServer) AddMiddlewareFunc(f gin.HandlerFunc) {
	httpSRV.mdw_funcs = append(httpSRV.mdw_funcs, f)
}
func (httpSRV *HTTPServer) AuthMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		//
		tokenString := ""
		authHeader := c.GetHeader("Authorization")
		if authHeader == "" {
			//get token from url parameter
			token := c.Query("token")
			if token == "" {
				c.JSON(http.StatusUnauthorized, gin.H{"code": 16, "msg": "Authorization header is required", "message": "_UNAUTHENTICATED_"})
				c.Abort()
				return
			}
			tokenString = token
		} else {
			tokenString = strings.TrimPrefix(authHeader, "Bearer ")
		}
		claims, err := jwt.VerifyJWTToken(httpSRV.token_authen, tokenString)
		if err != nil {
			c.JSON(http.StatusUnauthorized, gin.H{"code": 16, "msg": "Invalid token", "message": "_UNAUTHENTICATED_"})
			c.Abort()
			return
		}
		//
		c.Set("user_id", utils.ItoString(claims.UserID))
		c.Set("role_id", utils.ItoString(claims.RoleID))
		c.Set("org_id", utils.ItoString(claims.OrgID))
		c.Set("token", tokenString)
		c.Set("session_id", utils.ItoString(claims.SessionID))
		c.Next()
	}
}
