package postgres

import (
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/config/vault"
	dbcf "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db/postgres/config"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"go.uber.org/zap"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
	"gorm.io/gorm/schema"
	"moul.io/zapgorm2"
)

func GormInit(config *vault.Vault, gcf *gorm.Config) (db *gorm.DB, err error) {
	log.Info("Initialing Postgres Gorm DB...")
	if config == nil {
		return nil, errors.New("Vault Config is nil")
	}
	service_name := config.GetServiceName()
	service_config_path := strings.ReplaceAll(service_name, ".", "/")
	//golbal config
	global_db_config_path := fmt.Sprintf("%s/%s", service_config_path, "db/postgres")
	global_config_map := dbcf.GetConfig(config, global_db_config_path)
	//get db info
	host := global_config_map["HOST"]
	user := global_config_map["USERNAME"]
	pass := global_config_map["PASSWORD"]
	dbname := global_config_map["DB"]
	//other info
	timezone := "UTC"
	ssl_mode := "disable"
	port := "5432"
	if global_config_map["PORT"] != "" {
		port = global_config_map["PORT"]
	}
	if global_config_map["TIME_ZONE"] != "" {
		timezone = global_config_map["TIME_ZONE"]
	}
	if global_config_map["USE_SSL"] == "true" {
		ssl_mode = "enable"
	}
	//log level default based on ENV
	db_log_level := "error"
	env := os.Getenv("ENV")
	if env == "local" {
		db_log_level = "info"
	}
	//orverite log level from Vault config
	if global_config_map["GORM_LOG_LEVEL"] != "" {
		db_log_level = global_config_map["GORM_LOG_LEVEL"]
	}
	logLevel := logger.Silent
	if db_log_level == "info" {
		logLevel = logger.Info
	} else if db_log_level == "warn" {
		logLevel = logger.Warn
	} else if db_log_level == "error" {
		logLevel = logger.Error
	}

	//dns
	dsn := fmt.Sprintf("host=%s user=%s password=%s dbname=%s port=%s sslmode=%s TimeZone=%s", host, user, pass, dbname, port, ssl_mode, timezone)
	//gorm log
	logger := zapgorm2.New(zap.L())
	logger.SetAsDefault() // optional: configure gorm to use this zapgorm.Logger for callbacks
	logger.LogLevel = logLevel
	//default gorm config
	gorm_cfg := &gorm.Config{}
	//overwrite gorm config from external
	if gcf != nil {
		gorm_cfg = gcf
	}
	gorm_cfg.Logger = logger
	gorm_cfg.NamingStrategy = schema.NamingStrategy{
		SingularTable: true,
	}
	gormDB, err := gorm.Open(postgres.Open(dsn), gorm_cfg)
	if err != nil {
		panic("failed to connect database")
		return nil, err
	}
	return gormDB, nil

}
func GormInitByPath(config *vault.Vault, gcf *gorm.Config, path string) (db *gorm.DB, err error) {
	log.Info("Initialing Postgres Gorm DB...")
	if config == nil {
		return nil, errors.New("Vault Config is nil")
	}
	global_config_map := dbcf.GetConfig(config, path)
	//get db info
	host := global_config_map["HOST"]
	user := global_config_map["USERNAME"]
	pass := global_config_map["PASSWORD"]
	dbname := global_config_map["DB"]
	//other info
	timezone := "UTC"
	ssl_mode := "disable"
	port := "5432"
	if global_config_map["PORT"] != "" {
		port = global_config_map["PORT"]
	}
	if global_config_map["TIME_ZONE"] != "" {
		timezone = global_config_map["TIME_ZONE"]
	}
	if global_config_map["USE_SSL"] == "true" {
		ssl_mode = "enable"
	}
	//log level default based on ENV
	db_log_level := "error"
	env := os.Getenv("ENV")
	if env == "local" {
		db_log_level = "info"
	}

	logLevel := logger.Silent
	if db_log_level == "info" {
		logLevel = logger.Info
	} else if db_log_level == "warn" {
		logLevel = logger.Warn
	} else if db_log_level == "error" {
		logLevel = logger.Error
	}
	//dns
	dsn := fmt.Sprintf("host=%s user=%s password=%s dbname=%s port=%s sslmode=%s TimeZone=%s", host, user, pass, dbname, port, ssl_mode, timezone)
	//gorm log
	logger := zapgorm2.New(zap.L())
	logger.SetAsDefault() // optional: configure gorm to use this zapgorm.Logger for callbacks
	logger.LogLevel = logLevel
	//default gorm config
	gorm_cfg := &gorm.Config{}
	//overwrite gorm config from external
	if gcf != nil {
		gorm_cfg = gcf
	}
	gorm_cfg.Logger = logger
	gorm_cfg.NamingStrategy = schema.NamingStrategy{
		SingularTable: true,
	}
	gormDB, err := gorm.Open(postgres.Open(dsn), gorm_cfg)
	if err != nil {
		panic("failed to connect database")
		return nil, err
	}
	return gormDB, nil

}
