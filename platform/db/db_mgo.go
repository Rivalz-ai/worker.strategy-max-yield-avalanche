package db

import (
	"fmt"

	"context"

	e "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/error"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/config/vault"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db/mongo"
	dbcf "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db/mongo/config"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/encrypt"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	"go.mongodb.org/mongo-driver/bson"
	mgoDriver "go.mongodb.org/mongo-driver/mongo"

	//"errors"
	"strings"
)

type MongoDB struct {
	Cols          map[string]*mongo.Collection
	Conn          map[string]*mongo.Client
	ConnUnique    map[string]*mongo.Client
	Config        *vault.Vault
	map_conn_cols map[string][]string
}

/*
collections: list struct of collections need to be create collections[collection_name]=collection struct schema
*/
func (mgo *MongoDB) Initial(config *vault.Vault, collections map[string]interface{}) *e.Error {
	log.Info("Initialing Mongo DB...")
	if mgo.Config == nil {
		mgo.Config = config
	}
	if len(mgo.Cols) == 0 {
		mgo.Cols = make(map[string]*mongo.Collection)
		mgo.map_conn_cols = make(map[string][]string)
	}
	if len(mgo.Conn) == 0 {
		mgo.Conn = make(map[string]*mongo.Client)
	}
	if len(mgo.ConnUnique) == 0 {
		mgo.ConnUnique = make(map[string]*mongo.Client)
	}
	if collections == nil {
		return e.New("Collection schema is empty", "MONGO_DB", "INIT_CONNECTION")
	}
	//
	service_name := mgo.Config.GetServiceName()
	service_config_path := strings.ReplaceAll(service_name, ".", "/")
	//golbal config
	global_db_config_path := fmt.Sprintf("%s/%s", service_config_path, "db/general")
	global_config_map := dbcf.GetConfig(mgo.Config, global_db_config_path)
	//db config
	db_config_path := fmt.Sprintf("%s/%s", service_config_path, "db")
	//get all collection
	cols := mgo.Config.ListItemByPath(db_config_path)
	//

	//init DB connection
	var config_map map[string]string
	var real_collection map[string]string = make(map[string]string)
	if len(cols) > 0 {
		//create all db connections
		for _, col := range cols {
			if col != "general" {
				db_path := fmt.Sprintf("%s/%s", db_config_path, col)
				local_config_map := dbcf.GetConfig(mgo.Config, db_path)
				config_map = dbcf.MergeConfig(global_config_map, local_config_map)
				col_path := db_path + "/COLLECTION"
				col_name := mgo.Config.ReadVAR(col_path)
				if utils.MapI_contains(collections, col) {
					err := mgo.initialDBConn(config_map, collections[col], col_name, col)
					if err != nil {
						panic("Error MongoDB: " + err.Error())
						return err
					}
					real_collection[col] = col_name
				}
			}
		}
		//bind collection to db connection
		for hash, _ := range mgo.Conn {
			list_cols := "Mongo DB collections: "
			mgo.Conn[hash].OnConnected = func(database *mgoDriver.Database) error {
				for _, col := range mgo.map_conn_cols[hash] {
					mgo.Cols[col].ApplyDatabase(database)
					list_cols = fmt.Sprintf("%s, %s", list_cols, col)
					//check collection exist, if not panic for restart; default always check
					if config_map["CHECK_DB"] != "0" && config_map["CHECK_DB"] != "false" {
						coll, _ := database.ListCollectionNames(context.Background(), bson.D{{"name", real_collection[col]}})
						//coll, _ := database.ListCollectionNames(context.Background(), bson.D{{}})
						//panic("MongoDB Collection not found: "+real_collection[col])
						if len(coll) == 0 {
							panic("MongoDB Collection not found: " + col)
							//return e.New("Collection not found: "+col, "MONGO_DB", "INIT_CONNECTION")
						}
					}
				}
				return nil
			}

			err := mgo.Conn[hash].Connect()
			if err != nil {
				//panic for restart pod
				panic("MongoDB Error: " + err.Error())
				return e.New(err.Error(), "MONGO_DB", "INIT_CONNECTION")
			}
			//defer session.EndSession(context.TODO())
			//
			list_cols = fmt.Sprintf("HOST:%s %s: %s", config_map["HOST"], list_cols, " connected")
			log.Info(list_cols, "MONGO_DB", "INIT_CONNECTION")
		}
	}
	fmt.Printf("MONGO NUM CONN: %+v\r\n", len(mgo.ConnUnique))
	return nil
}

func (mgo *MongoDB) InitialByConfigPath(config *vault.Vault, path, collection_name string, collection_struct interface{}) *e.Error {
	if mgo.Config == nil {
		mgo.Config = config
	}
	if len(mgo.Cols) == 0 {
		mgo.Cols = make(map[string]*mongo.Collection)
		mgo.map_conn_cols = make(map[string][]string)
	}
	if len(mgo.Conn) == 0 {
		mgo.Conn = make(map[string]*mongo.Client)
	}
	if len(mgo.ConnUnique) == 0 {
		mgo.ConnUnique = make(map[string]*mongo.Client)
	}
	service_name := mgo.Config.GetServiceName()
	service_config_path := strings.ReplaceAll(service_name, ".", "/")
	db_config_path := fmt.Sprintf("%s/%s", service_config_path, path)
	config_map := dbcf.GetConfig(mgo.Config, db_config_path)
	//init db connection
	err := mgo.initialDBConn(config_map, collection_struct, collection_name, collection_name)
	if err != nil {
		return err
	}
	//applly collection
	db_info_str := fmt.Sprintf("%s%s%s", config_map["HOST"], config_map["DB"], config_map["COLLECTION"])
	hash := encrypt.HashMD5(db_info_str)
	mgo.Conn[hash].OnConnected = func(database *mgoDriver.Database) error {
		mgo.Cols[collection_name].ApplyDatabase(database)
		return nil
	}
	return nil
}

/*
 */
func (mgo *MongoDB) initialDBConn(config_map map[string]string, collection interface{}, col, key string) *e.Error {
	//check config exists
	if !utils.Map_contains(config_map, "HOST") || config_map["HOST"] == "" {
		panic("MongoDB Host not found")
		return e.New("Host not found", "INIT_CONNECTION")
	}
	if !utils.Map_contains(config_map, "USERNAME") || config_map["USERNAME"] == "" {
		panic("MongoDB Username not found")
		return e.New("Username not found", "INIT_CONNECTION")
	}
	if !utils.Map_contains(config_map, "PASSWORD") || config_map["PASSWORD"] == "" {
		panic("MongoDB Password not found")
		return e.New("Password not found", "INIT_CONNECTION")
	}
	if !utils.Map_contains(config_map, "DB") || config_map["DB"] == "" {
		panic("MongoDB DB not found")
		return e.New("DB not found", "INIT_CONNECTION")
	}
	if !utils.Map_contains(config_map, "AUTHDB") || config_map["AUTHDB"] == "" {
		panic("MongoDB AuthenDB not found")
		return e.New("AuthDB not found", "INIT_CONNECTION")
	}

	db_info_str := fmt.Sprintf("%s%s%s", config_map["HOST"], config_map["DB"], col)
	db_info_unique := fmt.Sprintf("%s%s", config_map["HOST"], config_map["DB"])
	hash_db_info := encrypt.HashMD5(db_info_str)
	//create collection instance
	mgo.Cols[key] = &mongo.Collection{
		ColName:        col,
		TemplateObject: collection,
	}
	//create connections
	if !mongo.MapCusorI_contains(mgo.Conn, hash_db_info) {
		db_cfg := mongo.MapToDBConfig(config_map)
		isActiveAPM := false
		if config_map["ENABLE_APM"] != "" && (config_map["ENABLE_APM"] == "1" || config_map["ENABLE_APM"] == "true") {
			isActiveAPM = true
		}
		if !mongo.MapCusorI_contains(mgo.ConnUnique, db_info_unique) { //new db connection
			mgo.Conn[hash_db_info] = mongo.NewClient(db_cfg)
			if isActiveAPM {
				mgo.Conn[hash_db_info].SetAPMEnable(isActiveAPM)
				fmt.Println("MONGO Initial APM: ", config_map["HOST"], config_map["DB"])
			}
			mgo.ConnUnique[db_info_unique] = mgo.Conn[hash_db_info]
		} else { //existing db connection
			mgo.Conn[hash_db_info] = mgo.ConnUnique[db_info_unique]
		}

	}
	mgo.map_conn_cols[hash_db_info] = append(mgo.map_conn_cols[hash_db_info], key)
	return nil
}
func (mgo *MongoDB) Clean() {
	if mgo.Conn != nil {
		for _, c := range mgo.Conn {
			c.Disconnect()
		}
	}
}
