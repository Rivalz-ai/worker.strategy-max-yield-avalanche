package postgres

import (
	"context"
	"fmt"
	"strings"

	e "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/error"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/config/vault"
	dbcf "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db/postgres/config"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	//"errors"
	//"reflect"
	"time"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	"go.elastic.co/apm/module/apmpgxv5/v2"
	//"reflect"
)

type Configuration struct {
	Host            string
	Port            string
	Username        string
	Password        string
	DatabaseName    string
	SSL             bool
	TimeZone        string
	EnableAPM       bool
	MaxConn         int
	MinConns        int
	MaxIdleConn     int
	MaxLifeTimeConn int
	ConnTimeout     int
}

type PgConn struct {
	Config      *vault.Vault
	Conn        *pgxpool.Pool
	TablePrefix string
	ServerCfg   *Configuration
}

func (pg *PgConn) Initial(config *vault.Vault) *e.Error {
	log.Info("Initialing Postgres DB...")
	if pg.Config == nil {
		pg.Config = config
	}
	service_name := pg.Config.GetServiceName()
	service_config_path := strings.ReplaceAll(service_name, ".", "/")
	//golbal config
	global_db_config_path := fmt.Sprintf("%s/%s", service_config_path, "db/postgres")
	global_config_map := dbcf.GetConfig(pg.Config, global_db_config_path)
	//
	ssl := false
	if global_config_map["USE_SSL"] == "true" || global_config_map["USE_SSL"] == "1" {
		ssl = true
	}
	enable_apm := false
	if global_config_map["ENABLE_APM"] == "true" || global_config_map["ENABLE_APM"] == "1" {
		enable_apm = true
	}
	//fmt.Printf("%+v\r\n",global_config_map)
	db_cfg := Configuration{
		Host:            global_config_map["HOST"],
		Port:            global_config_map["PORT"],
		Username:        global_config_map["USERNAME"],
		Password:        global_config_map["PASSWORD"],
		DatabaseName:    global_config_map["DB"],
		SSL:             ssl,
		TimeZone:        global_config_map["TIME_ZONE"],
		EnableAPM:       enable_apm,
		MaxConn:         utils.ItoInt(global_config_map["MAX_CONN"]),
		MinConns:        utils.ItoInt(global_config_map["MIN_CONN"]),
		MaxIdleConn:     utils.ItoInt(global_config_map["MAX_IDLE_CONN"]),
		MaxLifeTimeConn: utils.ItoInt(global_config_map["MAX_LIFETIME_CON"]),
		ConnTimeout:     utils.ItoInt(global_config_map["CONN_TIMEOUT"]),
	}
	pg.ServerCfg = &db_cfg
	pg.TablePrefix = global_config_map["TABLE_PREFIX"]
	var errdb *e.Error
	pg.Conn, errdb = NewPgClient(db_cfg)
	if errdb != nil {
		panic("Postgres Error: " + errdb.Error())
		return errdb
	}
	log.Info("Install Postgres DB was success")
	return nil
}
func (pg *PgConn) InitialByPath(config *vault.Vault, path string) *e.Error {
	log.Info("Initialing Postgres DB...")
	if pg.Config == nil {
		pg.Config = config
	}
	//golbal config
	global_config_map := dbcf.GetConfig(pg.Config, path)
	//
	ssl := false
	if global_config_map["USE_SSL"] == "true" || global_config_map["USE_SSL"] == "1" {
		ssl = true
	}
	enable_apm := false
	if global_config_map["ENABLE_APM"] == "true" || global_config_map["ENABLE_APM"] == "1" {
		enable_apm = true
	}
	//fmt.Printf("%+v\r\n",global_config_map)
	db_cfg := Configuration{
		Host:         global_config_map["HOST"],
		Port:         global_config_map["PORT"],
		Username:     global_config_map["USERNAME"],
		Password:     global_config_map["PASSWORD"],
		DatabaseName: global_config_map["DB"],
		SSL:          ssl,
		TimeZone:     global_config_map["TIME_ZONE"],
		EnableAPM:    enable_apm,
	}
	pg.ServerCfg = &db_cfg
	pg.TablePrefix = global_config_map["TABLE_PREFIX"]
	var errdb *e.Error
	pg.Conn, errdb = NewPgClient(db_cfg)
	if errdb != nil {
		panic("Postgres Error: " + errdb.Error())
		return errdb
	}
	log.Info("Install Postgres DB was success")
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
func (pg *PgConn) Insert(ctx context.Context, table string, row interface{}, args ...interface{}) (int, *e.Error) {
	_type := utils.Type(row)
	//
	data_row := utils.Dictionary()
	switch _type {
	case "map":
		m, err := utils.ItoDictionary(row)
		if err != nil {
			return 0, e.New(err.Error(), "CONVERT_INTERFACE_TO_MAP")
		}
		data_row = m
	case "struct":
		m, err := utils.StructToMap(row)
		if err != nil {
			return 0, e.New(err.Error(), "CONVERT_STRUCT_TO_MAP")
		}
		data_row = m
	default:
		return 0, e.New("type of Doc["+_type+"] not support, only map,struct,string was accept", "DOC_TYPE_NOT_SUPPORT")
	}
	sql := `INSERT INTO ` + pg.TablePrefix + table + ` (%s) VALUES (%s)`
	var sql_fields []string
	var sql_vals_var []string
	var sql_vals []interface{}
	i := 1
	for k, v := range data_row {
		sql_fields = append(sql_fields, `"`+k+`"`)
		sql_vals_var = append(sql_vals_var, "$"+utils.ItoString(i))
		sql_vals = append(sql_vals, v)
		i++
	}
	sql = fmt.Sprintf(sql, strings.Join(sql_fields, ","), strings.Join(sql_vals_var, ","))
	//fmt.Println(sql)
	check := false
	if len(args) > 0 {
		r, _ := utils.ItoBool(args[0])
		if r {
			check = true
		}
	}
	if check {
		sql += ` returning id;`
		var id int
		err := pg.Conn.QueryRow(ctx, sql, sql_vals...).Scan(&id)
		if err != nil {
			return 0, e.New(err.Error(), "PG_INSERT", sql)
		}
		return id, nil
	} else {
		_, err := pg.Conn.Exec(ctx, sql, sql_vals...)
		if err != nil {
			return 0, e.New(err.Error(), "PG_INSERT", sql)
		}
		return 0, nil
	}
	return 0, nil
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
func (pg *PgConn) InsertMany(ctx context.Context, table string, rows interface{}, args ...interface{}) (int64, *e.Error) {
	if rows == nil {
		return 0, e.New("Data is required", "DATA_INVALID")
	}
	arr, err := utils.ItoSlice(rows)
	if err != nil {
		return 0, e.New("Data is not matrix", "DATA_INVALID")
	}
	if len(arr) == 0 {
		return 0, nil
	}
	row := arr[0]
	if utils.Type(row) == "array" { // [][]interface{}
		if len(args) == 0 { //require
			return 0, e.New("Fields name is require", "DATA_INVALID")
		}
		fields, err := utils.ItoSliceString(args[0])
		if err != nil {
			return 0, e.New("Fields name is nbt string array", "DATA_INVALID")
		}
		var values [][]interface{}
		for i, row_i := range arr {
			var val []interface{}
			arr, err := utils.ItoSlice(row_i)
			if err != nil {
				log.Error("row [" + utils.ItoString(i) + "] not is array")
				continue
			}
			for _, v := range arr {
				val = append(val, v)
			}
			values = append(values, val)
		}
		copyCount, err := pg.Conn.CopyFrom(
			ctx,
			pgx.Identifier{pg.TablePrefix + table},
			fields,
			pgx.CopyFromRows(values),
		)
		if err != nil {
			return 0, e.New(err.Error(), "DB_INSERT")
		}
		return copyCount, nil
	} else { //[][]struct
		//get fields name

		m, err := utils.ItoDictionary(row)
		if err != nil {
			return 0, e.New("data not is struct", "DATA_INVALID")
		}
		var fields []string
		for k := range m {
			fields = append(fields, k)
		}
		var values [][]interface{}
		for i, row := range arr {
			m, err := utils.ItoDictionary(row)
			if err != nil {
				log.Error("row [" + utils.ItoString(i) + "] not is struct")
				continue

			}
			var val []interface{}
			for _, k := range fields {
				if m[k] != nil {
					val = append(val, m[k])
				}
			}
			if len(fields) != len(val) {
				log.Error("row [" + utils.ItoString(i) + "] not enough value")
				continue
			}
			values = append(values, val)
		}
		copyCount, err := pg.Conn.CopyFrom(
			ctx,
			pgx.Identifier{pg.TablePrefix + table},
			fields,
			pgx.CopyFromRows(values),
		)
		if err != nil {
			return 0, e.New(err.Error(), "DB_INSERT")
		}
		return copyCount, nil
	}
	return 0, nil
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
func (pg *PgConn) Upsert(ctx context.Context, table string, row interface{}, where_fields []string) (bool, *e.Error) {
	if len(where_fields) == 0 {
		return false, e.New("Where field for upsert is require", "DATA_INVALID")
	}
	_type := utils.Type(row)
	//
	data_row := utils.Dictionary()
	switch _type {
	case "map":
		m, err := utils.ItoDictionary(row)
		if err != nil {
			return false, e.New(err.Error(), "CONVERT_INTERFACE_TO_MAP")
		}
		data_row = m
	case "struct":
		m, err := utils.StructToMap(row)
		if err != nil {
			return false, e.New(err.Error(), "CONVERT_STRUCT_TO_MAP")
		}
		data_row = m
	default:
		return false, e.New("type of Doc["+_type+"] not support, only map,struct,string was accept", "DOC_TYPE_NOT_SUPPORT")
	}
	sql := `INSERT INTO ` + fmt.Sprintf("%s%s", pg.TablePrefix, table) + ` (%s) VALUES (%s) 
			ON CONFLICT(%s) 
			DO UPDATE SET %s
		`
	var sql_fields []string
	var sql_vals_var []string
	var sql_vals []interface{}
	var upsert []string
	i := 1

	// Set insert fields
	for k, v := range data_row {
		sql_fields = append(sql_fields, `"`+k+`"`)
		sql_vals_var = append(sql_vals_var, fmt.Sprintf("$%d", i))
		sql_vals = append(sql_vals, v)
		i++
	}

	// Set upsert fields
	for k, v := range data_row {
		if !utils.Contains(where_fields, k) {
			upsert = append(upsert, fmt.Sprintf("%s=COALESCE($%d, EXCLUDED.%s)", k, i, k))
			sql_vals = append(sql_vals, v)
			i++
		}
	}

	sql = fmt.Sprintf(sql, strings.Join(sql_fields, ","), strings.Join(sql_vals_var, ","), strings.Join(where_fields, ","), strings.Join(upsert, ","))
	res, err := pg.Conn.Exec(ctx, sql, sql_vals...)
	if err != nil {
		return false, e.New(err.Error(), "PG_UPSERT", sql)
	}
	if res.RowsAffected() > 0 {
		return true, nil
	}
	return false, nil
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
func (pg *PgConn) UpsertMany(ctx context.Context, table string, rows interface{}, where_fields []string, args ...interface{}) *e.Error {
	if len(where_fields) == 0 {
		return e.New("Where field for upsert is require", "DATA_INVALID")
	}
	if rows == nil {
		return e.New("Data is required", "DATA_INVALID")
	}
	arr, err := utils.ItoSlice(rows)
	if err != nil {
		return e.New("Data is not matrix", "DATA_INVALID")
	}
	if len(arr) == 0 {
		return nil
	}
	row := arr[0]
	if utils.Type(row) == "array" { // [][]interface{}
		if len(args) == 0 { //require
			return e.New("Fields name is require", "DATA_INVALID")
		}
		fields, err := utils.ItoSliceString(args[0])
		if err != nil {
			return e.New("Fields name is nbt string array", "DATA_INVALID")
		}
		batch := &pgx.Batch{}
		for i, row_i := range arr {
			sql := `INSERT INTO ` + pg.TablePrefix + table + ` (%s) VALUES (%s) 
				ON CONFLICT(%s) 
				DO UPDATE SET %s
			`
			var sql_vals_var []string
			var sql_vals []interface{}
			var upsert []string
			for _, f := range fields {
				upsert = append(upsert, f+"=EXCLUDED."+f)
			}
			//
			arr, err := utils.ItoSlice(row_i)
			if err != nil {
				log.Error("row [" + utils.ItoString(i) + "] not is array")
				continue
			}
			for j, v := range arr {
				sql_vals_var = append(sql_vals_var, "$"+utils.ItoString(j+1))
				sql_vals = append(sql_vals, v)
			}
			sql = fmt.Sprintf(sql, strings.Join(fields, ","), strings.Join(sql_vals_var, ","), strings.Join(where_fields, ","), strings.Join(upsert, ","))
			//fmt.Println(sql)
			batch.Queue(sql, sql_vals...)
		}
		br := pg.Conn.SendBatch(ctx, batch)
		err = br.Close()
		if err != nil {
			return e.New(err.Error(), "ERROR_UPSERT_MANY")
		}
		return nil
	} else { //[][]struct
		//get fields name

		m, err := utils.ItoDictionary(row)
		if err != nil {
			return e.New("data not is struct", "DATA_INVALID")
		}
		var fields []string
		for k := range m {
			fields = append(fields, k)
		}
		batch := &pgx.Batch{}
		for i, row := range arr {
			var sql_vals_var []string
			var sql_vals []interface{}
			var upsert []string
			sql := `INSERT INTO ` + pg.TablePrefix + table + ` (%s) VALUES (%s) 
				ON CONFLICT(%s) 
				DO UPDATE SET %s
			`
			m, err := utils.ItoDictionary(row)
			if err != nil {
				log.Error("row [" + utils.ItoString(i) + "] not is struct")
				continue

			}
			j := 1
			for _, k := range fields {
				if m[k] != nil {
					sql_vals_var = append(sql_vals_var, "$"+utils.ItoString(j))
					sql_vals = append(sql_vals, m[k])
					upsert = append(upsert, k+"=EXCLUDED."+k)
					j++
				}
			}
			if len(fields) != len(sql_vals) {
				log.Error("row [" + utils.ItoString(i) + "] not enough value")
				continue
			}
			sql = fmt.Sprintf(sql, strings.Join(fields, ","), strings.Join(sql_vals_var, ","), strings.Join(where_fields, ","), strings.Join(upsert, ","))
			//fmt.Println(sql)
			batch.Queue(sql, sql_vals...)
		}
		br := pg.Conn.SendBatch(ctx, batch)
		err = br.Close()
		if err != nil {
			return e.New(err.Error(), "ERROR_UPSERT_MANY")
		}
		return nil
	}
	return nil
}

// delete in case table has id field, and it is primary
func (pg *PgConn) DeleteByID(ctx context.Context, table string, id int64) {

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
func (pg *PgConn) DeleteMany(ctx context.Context, table string, filter interface{}) (int64, *e.Error) {
	_type := utils.Type(filter)
	//
	where_fields := utils.Dictionary()
	switch _type {
	case "map":
		m, err := utils.ItoDictionary(filter)
		if err != nil {
			return 0, e.New(err.Error(), "CONVERT_INTERFACE_TO_MAP")
		}
		where_fields = m
	case "struct":
		m, err := utils.StructToMap(filter)
		if err != nil {
			return 0, e.New(err.Error(), "CONVERT_STRUCT_TO_MAP")
		}
		where_fields = m
	default:
		return 0, e.New("type of where fields ["+_type+"] not support, only map,struct,string was accept", "DOC_TYPE_NOT_SUPPORT")
	}
	sql := `delete from ` + pg.TablePrefix + table + ` where %s`
	var sql_vals_var []string
	var sql_fields []string
	var sql_vals []interface{}
	i := 1
	for k, v := range where_fields {
		sql_fields = append(sql_fields, `"`+k+`"`)
		sql_vals_var = append(sql_vals_var, k+"=$"+utils.ItoString(i))
		sql_vals = append(sql_vals, v)
		i++
	}
	sql = fmt.Sprintf(sql, strings.Join(sql_vals_var, " and "))
	res, err := pg.Conn.Exec(ctx, sql, sql_vals...)
	if err != nil {
		return 0, e.New(err.Error(), "PG_DELETE", sql)
	}
	return res.RowsAffected(), nil
}
func (pg *PgConn) UpdateByID(ctx context.Context, table string, row interface{}) {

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
func (pg *PgConn) Update(ctx context.Context, table string, update_data_row interface{}, filter interface{}, args ...interface{}) *e.Error {
	if update_data_row == nil {
		return e.New("Data is required", "DATA_INVALID")
	}
	where_type := utils.Type(filter)
	//where map
	where_fields := utils.Dictionary()
	switch where_type {
	case "map":
		m, err := utils.ItoDictionary(filter)
		if err != nil {
			return e.New(err.Error(), "CONVERT_INTERFACE_TO_MAP")
		}
		where_fields = m
	case "struct":
		m, err := utils.StructToMap(filter)
		if err != nil {
			return e.New(err.Error(), "CONVERT_STRUCT_TO_MAP")
		}
		where_fields = m
	default:
		return e.New("type of where fields ["+where_type+"] not support, only map,struct,string was accept", "DOC_TYPE_NOT_SUPPORT")
	}
	if len(where_fields) == 0 {
		return e.New("Where clause is empty")
	}
	//
	row_type := utils.Type(update_data_row)
	//
	data_row := utils.Dictionary()
	switch row_type {
	case "map":
		m, err := utils.ItoDictionary(update_data_row)
		if err != nil {
			return e.New(err.Error(), "CONVERT_INTERFACE_TO_MAP")
		}
		data_row = m
	case "struct":
		m, err := utils.StructToMap(update_data_row)
		if err != nil {
			return e.New(err.Error(), "CONVERT_STRUCT_TO_MAP")
		}
		data_row = m
	default:
		return e.New("type of Doc["+row_type+"] not support, only map,struct,string was accept", "DOC_TYPE_NOT_SUPPORT")
	}
	if len(data_row) == 0 {
		return e.New("Update clause is empty")
	}
	//
	sql := `UPDATE ` + pg.TablePrefix + table + ` SET %s WHERE %s`
	var sql_vals_var []string
	var sql_vals []interface{}
	var sql_where_var []string
	i := 1
	for k, v := range data_row {
		sql_vals_var = append(sql_vals_var, k+"=$"+utils.ItoString(i))
		sql_vals = append(sql_vals, v)
		i++
	}
	for k, v := range where_fields {
		sql_where_var = append(sql_where_var, k+"=$"+utils.ItoString(i))
		sql_vals = append(sql_vals, v)
		i++
	}
	sql = fmt.Sprintf(sql, strings.Join(sql_vals_var, ","), strings.Join(sql_where_var, " AND "))
	//fmt.Println(sql)
	_, err_db := pg.Conn.Exec(ctx, sql, sql_vals...)
	if err_db != nil {
		return e.New(err_db.Error(), "PG_UPDATE", sql)
	}
	return nil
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
func (pg *PgConn) QueryMany(ctx context.Context, table string, query interface{}, args ...interface{}) (pgx.Rows, *e.Error) {
	var filter interface{}
	var queryBuilder *QueryBuilder
	_type := utils.GetType(query)
	if _type != "QueryBuilder" {
		_type = utils.Type(query)
		filter = query
	} else {
		qb, ok := query.(*QueryBuilder)
		if !ok {
			return nil, e.New("Query must is QueryBuilder Type", "CONVERT_QUERY_BILDER")
		}
		queryBuilder = qb
		_type = utils.Type(queryBuilder.Filter)
		filter = queryBuilder.Filter
	}

	//where
	where_fields := utils.Dictionary()
	var sql_vals_var []string
	var sql_vals []interface{}
	switch _type {
	case "map":
		m, err := utils.ItoDictionary(filter)
		if err != nil {
			return nil, e.New(err.Error(), "CONVERT_INTERFACE_TO_MAP")
		}
		where_fields = m
	case "struct":
		m, err := utils.StructToMap(filter)
		if err != nil {
			return nil, e.New(err.Error(), "CONVERT_STRUCT_TO_MAP")
		}
		where_fields = m
	default:
		return nil, e.New("type of where fields ["+_type+"] not support, only map,struct was accept", "DOC_TYPE_NOT_SUPPORT")
	}
	i := 1
	for k, v := range where_fields {
		sql_vals_var = append(sql_vals_var, k+"=$"+utils.ItoString(i))
		sql_vals = append(sql_vals, v)
		i++
	}
	//select
	var select_fields []string
	if queryBuilder != nil && len(queryBuilder.Select) > 0 {
		select_fields = queryBuilder.Select
	} else {
		if len(args) >= 4 {
			if utils.Type(args[3]) != "array" {
				return nil, e.New("Select fields must be string array", "DATA_INVALID")
			}
			arr, err := utils.ItoSliceString(args[3])
			if err != nil {
				return nil, e.New("Select fields must be string array", "DATA_INVALID")
			}
			select_fields = arr
		}
	}
	if len(select_fields) == 0 {
		select_fields = append(select_fields, "*")
	}
	//order by
	var order_by []string
	if queryBuilder != nil && len(queryBuilder.OrderBy) > 0 {
		for _, item := range queryBuilder.OrderBy {
			order_field := ""
			for j, v := range item {
				if j == 0 {
					order_field += v
				} else if j == 1 {
					if v == "1" {
						order_field += " desc"
					} else {
						order_field += " asc"
					}
				} else {
					break
				}

			}
			order_by = append(order_by, order_field)
		}
	} else {
		if len(args) >= 3 {
			if utils.Type(args[2]) != "array" {
				return nil, e.New("Order by fields must be [][]string", "DATA_INVALID")
			}
			arr, err := utils.ItoSlice(args[2])
			if err != nil {
				return nil, e.New("Order by fields must be [][]string", "DATA_INVALID")
			}
			for i, item := range arr {
				field, err := utils.ItoSliceString(item)
				if err != nil {
					log.Error("row [" + utils.ItoString(i) + "] not is array string")
					continue
				}
				order_field := ""
				for j, v := range field {
					if j == 0 {
						order_field += v
					} else if j == 1 {
						if v == "1" {
							order_field += " desc"
						} else {
							order_field += " asc"
						}
					} else {
						break
					}

				}
				order_by = append(order_by, order_field)
			}
		}
	}
	offset := int64(0)   //default
	limit := int64(1000) //default
	//offset
	if queryBuilder != nil && queryBuilder.Offset >= 0 {
		offset = queryBuilder.Offset
	}
	if len(args) >= 1 && offset == 0 {
		offset = utils.ItoInt64(args[0])
		if offset < 0 {
			offset = 0
		}
	}
	//limit
	if queryBuilder != nil && queryBuilder.Limit > 0 {
		limit = queryBuilder.Limit
	}
	if len(args) >= 2 && limit == 0 {
		limit = utils.ItoInt64(args[1])
		if limit < 0 {
			limit = 1000
		}
	}
	pagination := "offset " + utils.Int64ToS(offset) + " limit " + utils.Int64ToS(limit)
	sql := "select %s from " + pg.TablePrefix + table + " where %s order by %s %s"
	sql = fmt.Sprintf(sql, strings.Join(select_fields, ","), strings.Join(sql_vals_var, " and "), strings.Join(order_by, ","), pagination)
	if len(sql_vals) == 0 {
		sql = strings.ReplaceAll(sql, "where", "")
	}
	if len(order_by) == 0 {
		sql = strings.ReplaceAll(sql, "order by", "")
	}
	//fmt.Println(sql)
	//fmt.Println(sql_vals)
	rows, err := pg.Conn.Query(ctx, sql, sql_vals...)
	if err != nil {
		return nil, e.New(err.Error(), "PG_QUERY")
	}
	return rows, nil
}
func (pg *PgConn) Query(ctx context.Context, table string, row interface{}) {

}

/*
table: table name
sql: query string

	ex: select * from table where col1=$1 and col2=$2

args: parameter
*/
func (pg *PgConn) ExcuteSQL(ctx context.Context, sql string, args ...interface{}) (pgx.Rows, *e.Error) {
	rows, err_db := pg.Conn.Query(ctx, sql, args...)
	if err_db != nil {
		return nil, e.New(err_db.Error(), "PG_QuerySQL", sql)
	}
	//fmt.Printf("%+v\r\n",rows)
	return rows, nil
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
func (pg *PgConn) Count(ctx context.Context, table string, filter interface{}) (int64, *e.Error) {
	_type := utils.Type(filter)
	//
	where_fields := utils.Dictionary()
	switch _type {
	case "map":
		m, err := utils.ItoDictionary(filter)
		if err != nil {
			return 0, e.New(err.Error(), "CONVERT_INTERFACE_TO_MAP")
		}
		where_fields = m
	case "struct":
		m, err := utils.StructToMap(filter)
		if err != nil {
			return 0, e.New(err.Error(), "CONVERT_STRUCT_TO_MAP")
		}
		where_fields = m
	default:
		return 0, e.New("type of where fields ["+_type+"] not support, only map,struct,string was accept", "DOC_TYPE_NOT_SUPPORT")
	}
	sql := `select count(*) from ` + pg.TablePrefix + table + ` where %s`
	var sql_vals_var []string
	var sql_fields []string
	var sql_vals []interface{}
	i := 1
	for k, v := range where_fields {
		sql_fields = append(sql_fields, `"`+k+`"`)
		sql_vals_var = append(sql_vals_var, k+"=$"+utils.ItoString(i))
		sql_vals = append(sql_vals, v)
		i++
	}
	sql = fmt.Sprintf(sql, strings.Join(sql_vals_var, " and "))
	var count int64
	err := pg.Conn.QueryRow(ctx, sql, sql_vals...).Scan(&count)
	if err != nil {
		return 0, e.New(err.Error(), "PG_INSERT", sql)
	}
	return count, nil
}
func (pg *PgConn) Excute(ctx context.Context, sql string) {

}
func (pg *PgConn) GetHost() string {
	if pg.ServerCfg != nil {
		return pg.ServerCfg.Host
	}
	return ""
}
func (pg *PgConn) GetDB() string {
	if pg.ServerCfg != nil {
		return pg.ServerCfg.DatabaseName
	}
	return ""
}
func (pg *PgConn) GetUserName() string {
	if pg.ServerCfg != nil {
		return pg.ServerCfg.Username
	}
	return ""
}
func (pg *PgConn) GetPassword() string {
	if pg.ServerCfg != nil {
		return pg.ServerCfg.Password
	}
	return ""
}
func (pg *PgConn) GetPort() string {
	if pg.ServerCfg != nil {
		if pg.ServerCfg.Port == "" {
			return "5432"
		}
		return pg.ServerCfg.Port
	}
	return ""
}
func NewPgClient(conf Configuration) (*pgxpool.Pool, *e.Error) {
	if conf.Host == "" {
		conf.Host = "localhost"
	}
	if conf.Port == "" {
		conf.Port = "5432"
	}
	/*ssl_mode:="disable"
	if conf.SSL{
		ssl_mode="enable"
	}*/
	if conf.TimeZone == "" {
		conf.TimeZone = "UTC"
	}
	ctx := context.Background()
	connStr := fmt.Sprintf("postgres://%s:%s@%s:%s/%s", conf.Username, conf.Password, conf.Host, conf.Port, conf.DatabaseName)
	//dbpool, err := pgxpool.New(ctx, connStr) //v5
	config, err := pgxpool.ParseConfig(connStr)
	if err != nil {
		log.Error(err.Error(), "INIT_TIMESCALE_DB")
	}
	if conf.EnableAPM {
		apmpgxv5.Instrument(config.ConnConfig)
		fmt.Println("Postgres APM initial")
	}
	//try connection
	conn, err := pgx.Connect(ctx, connStr)
	if err != nil {
		return nil, e.NewErr(err)
	}
	defer conn.Close(ctx)
	//
	if conf.MaxConn > 0 {
		config.MaxConns = int32(conf.MaxConn)
	}
	if conf.MinConns > 0 {
		config.MinConns = int32(conf.MinConns)
	}
	if conf.MaxIdleConn > 0 { //minutes
		config.MaxConnLifetime = time.Minute * time.Duration(conf.MaxLifeTimeConn)
	}
	if conf.MaxLifeTimeConn > 0 {
		config.MaxConnIdleTime = time.Minute * time.Duration(conf.MaxIdleConn)
	}
	if conf.ConnTimeout > 0 { //second
		config.ConnConfig.ConnectTimeout = time.Second * time.Duration(conf.ConnTimeout)
	}
	//create pool
	dbpool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		log.Error(err.Error(), "INIT_TIMESCALE_DB")
		return nil, e.New(err.Error(), "INIT_TIMESCALE_DB", connStr)
	}
	return dbpool, nil
}
