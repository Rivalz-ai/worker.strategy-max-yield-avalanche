package db

import (
	//"fmt"
	"strings"
	//"errors"
	//"reflect"
	//"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	//"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5"
	//"go.elastic.co/apm/module/apmpgxv5/v2"
	"context"

	e "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/error"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/config/vault"
	postgres "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db/postgres"
	dbcf "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db/postgres/config"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service"
	"gorm.io/gorm"

	//"time"
	//"reflect"
	"fmt"
)

type PgDB struct {
	Config *vault.Vault
	Db     map[string]*postgres.PgConn
	DbGorm map[string]*gorm.DB
}

func (pg *PgDB) Initial(config *vault.Vault, pg_cfg *service.PostgresConfig) *e.Error {
	if pg.Config == nil {
		pg.Config = config
	}
	service_name := pg.Config.GetServiceName()
	service_path := strings.ReplaceAll(service_name, ".", "/")
	check, err_p := pg.Config.CheckPathExist(service_path + "/db/postgres")
	if err_p != nil {
		log.ErrorF(err_p.Msg(), "CHECK_PATH_SERVICE")
	}
	global_db_config_path := fmt.Sprintf("%s/%s", service_path, "db/postgres/general")
	global_config_map := dbcf.GetConfig(pg.Config, global_db_config_path)
	pg_mode := "pgpool" //or gorm, default pgxpool
	if global_config_map["PG_MODE"] != "" {
		pg_mode = global_config_map["PG_MODE"]
	}
	//
	var gorm_config *gorm.Config
	if pg_mode == "gorm" {
		pg.DbGorm = make(map[string]*gorm.DB)
		if pg_cfg != nil && pg_cfg.GormConfig != nil {
			gorm_config = pg_cfg.GormConfig
		}

	} else {
		pg.Db = make(map[string]*postgres.PgConn)
	}
	if check { //multi db
		db_list := pg.Config.ListItemByPath(service_path + "/db/postgres")
		for _, db := range db_list {
			if db == "general" {
				continue
			}
			if !Map_PgDBContains(pg.Db, db) {
				original_db := db
				if len(db_list) == 1 { //set default publish[main]
					db = "main"
				}
				if pg_mode == "gorm" {
					pg.DbGorm[db] = &gorm.DB{}
					var err error
					pg.DbGorm[db], err = postgres.GormInitByPath(pg.Config, gorm_config, service_path+"/db/postgres/"+db)
					if err != nil {
						panic(err)
					}
					if len(db_list) == 1 { //set pub[topic]=pub[main] in case dev want to direct push data without using PulishEvent method
						pg.DbGorm[original_db] = pg.DbGorm[db]
					}
				} else {
					pg.Db[db] = &postgres.PgConn{}
					//micro.Pub[event].SetNoUpdatePublishTime(true)
					err := pg.Db[db].InitialByPath(pg.Config, service_path+"/db/postgres/"+db)
					if err != nil {
						panic(err)
					}
					if len(db_list) == 1 { //set pub[topic]=pub[main] in case dev want to direct push data without using PulishEvent method
						pg.Db[original_db] = pg.Db[db]
					}
				}
			}
		}
	} else { //single db
		if pg_mode == "gorm" {
			pg.DbGorm["main"] = &gorm.DB{}
			var err error
			pg.DbGorm["main"], err = postgres.GormInit(pg.Config, gorm_config)
			if err != nil {
				panic(err)
			}
		} else {
			pg.Db["main"] = &postgres.PgConn{}
			err := pg.Db["main"].Initial(pg.Config)
			if err != nil {
				panic(err)
			}
		}
	}
	return nil
}

/*
1. INPUT
-table: table name, full table name is: Prefix + table name
-row: map or struct, data need to insert
-args:

	args[0] is true, false; if true return primary key of table with field name is Id, and it is auto increasement

2. OUTPUT
-int:

	!=0: inserted id if args[0]=true => primary key is id auto increasement,
	=0: table has no id field

-Error

	-Nil: success
	-!=nil: Error
*/
func (pg *PgDB) Insert(ctx context.Context, table string, row interface{}, args ...interface{}) (int, *e.Error) {
	if pg.Db["main"] == nil {
		return -1, e.New("default db main not init")
	}
	return pg.Db["main"].Insert(ctx, table, row, args...)
	//
}

/*
1. INPUT
-table: table name, full table name is: Prefix + table name
-rows:

		[][]interface{}: each row must has order same with fields
			+fields: []string: list field name is require in args
		[]interface{}: interface is a struct
	  - args ... interface{}
	    args[0] is string array field name, require if rows is [][]interface{}
	    2. OUTPUT

-int: total rows was inserted success
-Error

	-Nil: success
	-!=nil: Error
*/
func (pg *PgDB) InsertMany(ctx context.Context, table string, rows interface{}, args ...interface{}) (int64, *e.Error) {
	if pg.Db["main"] == nil {
		return -1, e.New("default db main not init")
	}
	return pg.Db["main"].InsertMany(ctx, table, rows, args...)
}

/*
1. INPUT
-table: table name, full table name is: Prefix + table name
-row: map or struct, data need to insert
- where_field: field1,field2... (primary key of this table)
2. OUTPUT
-bool:

	true: upsert
	false: insert

-Error

	-Nil: success
	-!=nil: Error
*/
func (pg *PgDB) Upsert(ctx context.Context, table string, row interface{}, where_fields []string) (bool, *e.Error) {
	if pg.Db["main"] == nil {
		return false, e.New("default db main not init")
	}
	return pg.Db["main"].Upsert(ctx, table, row, where_fields)
}

/*
1. INPUT
-table: table name, full table name is: Prefix + table name
-rows:

		[][]interface{}: each row must has order same with fields
			+fields: []string: list field name is require in args
		[]interface{}: interface is a struct
	  - where_fields: string array, unique fields/primary fields
	  - args ... interface{}
	    args[0] is string array field name, require if rows is [][]interface{}
	    2. OUTPUT

-Error

	-Nil: success
	-!=nil: Error
*/
func (pg *PgDB) UpsertMany(ctx context.Context, table string, rows interface{}, where_fields []string, args ...interface{}) *e.Error {
	if pg.Db["main"] == nil {
		return e.New("default db main not init")
	}
	return pg.Db["main"].UpsertMany(ctx, table, rows, where_fields, args...)
}

// delete in case table has id field, and it is primary
func (pg *PgDB) DeleteByID(ctx context.Context, table string, id int64) {

}

/*
1. INPUT
-table: table name, full table name is: Prefix + table name
-rows: map or struct, data need to insert
- where_fields: string array, unique fields/primary fields
2. OUTPUT
-int64: number of row was deleted
-Error

	-Nil: success
	-!=nil: Error
*/
func (pg *PgDB) DeleteMany(ctx context.Context, table string, filter interface{}) (int64, *e.Error) {
	if pg.Db["main"] == nil {
		return -1, e.New("default db main not init")
	}
	return pg.Db["main"].DeleteMany(ctx, table, filter)
}
func (pg *PgDB) UpdateByID(ctx context.Context, table string, row interface{}) {

}

/*
1. INPUT
-table: table name, full table name is: Prefix + table name
-rows: interface{}: interface is a struct
  - where_fields: string array, unique fields/primary fields
  - args ... interface{}
    args[0] is string array field name, require if rows is [][]interface{}
    2. OUTPUT

-Error

	-Nil: success
	-!=nil: Error
*/
func (pg *PgDB) Update(ctx context.Context, table string, update_data_row interface{}, filter interface{}, args ...interface{}) *e.Error {
	if pg.Db["main"] == nil {
		return e.New("default db main not init")
	}
	return pg.Db["main"].Update(ctx, table, update_data_row, filter, args...)
}

/*
table: table name
query:

	-QueryBuilder, if query type is query builder then args no need
	-map[string]interface{}
	-struct

args

	[0] int: offset
	[1] int: limit
	[2] [][]string,bool order by,
		ex: [][]string string {{"field1":"1"},{"field2":"0"}}; 0 asc, 1 desc
	[3] []string: select fields, ex: []{field1,field2}
*/
func (pg *PgDB) QueryMany(ctx context.Context, table string, query interface{}, args ...interface{}) (pgx.Rows, *e.Error) {
	if pg.Db["main"] == nil {
		return nil, e.New("default db main not init")
	}
	return pg.Db["main"].QueryMany(ctx, table, query, args...)
}
func (pg *PgDB) Query(ctx context.Context, table string, row interface{}) {

}

/*
table: table name
sql: query string

	ex: select * from table where col1=$1 and col2=$2

args: parameter
*/
func (pg *PgDB) ExcuteSQL(ctx context.Context, sql string, args ...interface{}) (pgx.Rows, *e.Error) {
	if pg.Db["main"] == nil {
		return nil, e.New("default db main not init")
	}
	return pg.Db["main"].ExcuteSQL(ctx, sql, args...)
}

/*
1. INPUT
-table: table name, full table name is: Prefix + table name
-filter:

	map[string]interface: keys of map will become where clause
	struct: interface is a struct, fields in struct will become where clause

2. OUTPUT
-int64: number of row was deleted
-Error

	-Nil: success
	-!=nil: Error
*/
func (pg *PgDB) Count(ctx context.Context, table string, filter interface{}) (int64, *e.Error) {
	if pg.Db["main"] == nil {
		return -1, e.New("default db main not init")
	}
	return pg.Db["main"].Count(ctx, table, filter)
}
func (pg *PgDB) Excute(ctx context.Context, sql string) {

}

func (pg *PgDB) GetHost() string {
	if pg.Db["main"].ServerCfg != nil {
		return pg.Db["main"].ServerCfg.Host
	}
	return ""
}
func (pg *PgDB) GetDB() string {
	if pg.Db["main"].ServerCfg != nil {
		return pg.Db["main"].ServerCfg.DatabaseName
	}
	return ""
}
func (pg *PgDB) GetUserName() string {
	if pg.Db["main"].ServerCfg != nil {
		return pg.Db["main"].ServerCfg.Username
	}
	return ""
}
func (pg *PgDB) GetPassword() string {
	if pg.Db["main"].ServerCfg != nil {
		return pg.Db["main"].ServerCfg.Password
	}
	return ""
}
func (pg *PgDB) GetPort() string {
	if pg.Db["main"].ServerCfg != nil {
		if pg.Db["main"].ServerCfg.Port == "" {
			return "5432"
		}
		return pg.Db["main"].ServerCfg.Port
	}
	return ""
}
func (pg *PgDB) GormDB() *gorm.DB {
	return pg.DbGorm["main"]
}
func Map_PgDBContains(m map[string]*postgres.PgConn, item string) bool {
	if len(m) == 0 {
		return false
	}
	if _, ok := m[item]; ok {
		return true
	}
	return false
}
