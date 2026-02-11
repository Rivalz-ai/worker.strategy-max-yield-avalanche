package db

import (
	"fmt"
	"strings"

	e "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/error"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/config/vault"
	influxDB "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db/influx"
	dbcf "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db/influx/config"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
)

type InfluxDB struct {
	Clients map[string]*influxDB.Measurement
	Config  *vault.Vault
}

func (inf *InfluxDB) Initial(config *vault.Vault, measurements map[string]interface{}) *e.Error {
	log.Info("Initialing Influx DB...", "INFLUX_DB")
	if inf.Config == nil {
		inf.Config = config
	}
	if len(inf.Clients) == 0 {
		inf.Clients = make(map[string]*influxDB.Measurement)
	}
	service_name := inf.Config.GetServiceName()
	service_config_path := strings.ReplaceAll(service_name, ".", "/")

	//config
	config_path := fmt.Sprintf("%s/%s", service_config_path, "influx")

	//init DB connection
	inf.LoadConfig(config_path, measurements)

	return nil
}

func (inf *InfluxDB) LoadConfig(path string, models map[string]interface{}) *e.Error {
	pathCols := inf.Config.ListItemByPath(path)
	for _, pCol := range pathCols {
		items := inf.Config.ListItemByPath(fmt.Sprintf("%s/%s", path, pCol))
		err := inf.LoadConnection(items, fmt.Sprintf("%s/%s", path, pCol), models)
		if err != nil {
			return err
		}
	}
	return nil
}

func (inf *InfluxDB) LoadConnection(measurements []string, configPath string, models map[string]interface{}) *e.Error {
	generalPath := fmt.Sprintf("%s/%s", configPath, "general")
	config_map := dbcf.GetConfig(inf.Config, generalPath)
	errConfig := ValidateConfig(config_map)
	if errConfig != nil {
		return errConfig
	}

	for _, mst := range measurements {
		if mst != "general" {
			db_path := fmt.Sprintf("%s/%s", configPath, mst)

			localConfMap := dbcf.GetLocalConfig(inf.Config, db_path)
			//serverURL := db_path + "/SERVER_URL"
			//token := db_path + "/TOKEN"
			//ogrName := db_path + "/ORG_NAME"
			//
			//if len(serverURL) != 0 && len(token) != 0 && len(ogrName) != 0 {
			//	localConfMap["SERVER_URL"] = serverURL
			//	localConfMap["TOKEN"] = token
			//	localConfMap["ORG_NAME"] = ogrName
			//}

			bucket_path := db_path + "/BUCKET_NAME"
			measurement_path := db_path + "/MEASUREMENT"
			bucket_name := inf.Config.ReadVAR(bucket_path)
			if bucket_name == "" {
				return e.New("BUCKET_NAME not found", "INFLUX_DB", "INIT_CONNECTION")
			}
			measurement_name := inf.Config.ReadVAR(measurement_path)
			if measurement_name == "" {
				return e.New("MEASUREMENT not found", "INFLUX_DB", "INIT_CONNECTION")
			}

			if utils.MapI_contains(models, measurement_name) {
				if len(localConfMap) != 0 {
					conn, err := influxDB.NewClient(influxDB.MapToDBConfig(localConfMap))
					if err != nil {
						panic("INFLUXDB Error" + err.Error())
						return e.New(err.Error(), "INFLUX_DB", "INIT_CONNECTION")
					}
					inf.Clients[measurement_name] = influxDB.NewMeasurement(conn, measurement_name, bucket_name)
				} else {
					conn, err := influxDB.NewClient(influxDB.MapToDBConfig(config_map))
					if err != nil {
						return e.New(err.Error(), "INFLUX_DB", "INIT_CONNECTION")
					}
					inf.Clients[measurement_name] = influxDB.NewMeasurement(conn, measurement_name, bucket_name)
				}
			}
		}

	}

	return nil
}

func ValidateConfig(config_map map[string]string) *e.Error {
	if !utils.Map_contains(config_map, "SERVER_URL") && config_map["SERVER_URL"] != "" {
		return e.New("Server URL not found", "INFLUX_DB", "INIT_CONNECTION")
	}
	if !utils.Map_contains(config_map, "TOKEN") && config_map["TOKEN"] != "" {
		return e.New("Token not found", "INFLUX_DB", "INIT_CONNECTION")
	}
	if !utils.Map_contains(config_map, "ORG_NAME") && config_map["ORG_NAME"] != "" {
		return e.New("Org name not found", "INFLUX_DB", "INIT_CONNECTION")
	}
	return nil
}

func (inf *InfluxDB) Clean() {
	if inf.Clients != nil {
		for _, c := range inf.Clients {
			c.DB.Close()
		}
	}
}
