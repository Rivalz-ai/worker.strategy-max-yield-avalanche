package main
import(
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service/micro"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service"
)
type Server struct {
	micro.Micro
}
func main(){
	pg_config:=service.PostgresConfig{
		Enable:true,
	}
	server.Initial("micro.client-resource.test",pg_config)

	//1. use map[string]interface{}
	row_map1:=map[string]interface{}{
		"time": "2023-11-21 04:28:21.741856",
		"field1":11,
		"field2":"test211",
		"v2":false,
	}
	row_map2:=map[string]interface{}{
		"time": "2023-11-21 04:32:57.494635",
		"field1":13,
		"field2":"test221",
		"v2":true,
	}
	var rows_map[]map[string]interface{}
	rows_map=append(rows_map,row_map1)
	rows_map=append(rows_map,row_map2)
	var primary_key[]string
	primary_key=append(primary_key,"field1")
	primary_key=append(primary_key,"time")
	//
	err:=server.Pg.UpsertMany("test",rows_map,primary_key)
	//err!=nil => if any row has fail when upsert then return error, all other row also can not upsert, upsert success when all rows were upserted successful
	//2. use struct
	type Test struct{
		Time *time.Time `json:"time,omitempty"`
		Field1 int  	`json:"field1,omitempty"`
		Field2 string   `json:"field2,omitempty"`
		V2 	   bool  	`json:"v2,omitempty"`	
	}
	row_struct1:=&Test{
		Time: time.Now().UTC(),
		Field1: 11,
		Field2: "test15",
		V2: true,
	}
	row_struct2:=&Test{
		Time: time.Now().UTC(),
		Field1: 13,
		Field2: "test13",
		V2: true,
	}
	var rows_struct[]Test
	rows_struct=append(rows_struct,row_struct1)
	rows_struct=append(rows_struct,row_struct2)

	var primary_key[]string
	primary_key=append(primary_key,"field1")
	primary_key=append(primary_key,"time")
	//
	is_upsert,err:=server.Pg.Upsert("test",rows_struct,primary_key)
	//is_upsert = true if update, false if insert new
	fmt.Println(err)  
	fmt.Println(new_id)// new_id >0 if table has "id" field is primary & auto increastment
}


/*row_map1:=map[string]interface{}{
		"time": "2023-11-21 04:28:21.741856",
		"field1":11,
		"field2":"test211",
		"v2":false,
	}
	row_map2:=map[string]interface{}{
		"time": "2023-11-21 04:32:57.494635",
		"field1":13,
		"field2":"test221",
		"v2":true,
	}
	var m[]map[string]interface{}
	m=append(m,row_map1)
	m=append(m,row_map2)
	var primary_key[]string
	primary_key=append(primary_key,"field1")
	primary_key=append(primary_key,"time")
	err:=server.Pg.UpsertMany("test",m,primary_key)