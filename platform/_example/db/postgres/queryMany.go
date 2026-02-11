package main
import(
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service/micro"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service"
	pg "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db/postgres"
)
type Server struct {
	micro.Micro
}
func main(){
	pg_config:=service.PostgresConfig{
		Enable:true,
	}
	server.Initial("micro.client-resource.test",pg_config)
	//type for mapping query result
	type product struct {
		Field1  int32 `db:"field1,omitempty"`
		Field2  string `db:"field2,omitempty`
		Time  *time.Time `db:"time,omitempty"`
		V2		bool `db:"v2,omitempty"`
	}
	//where => require
	where:=map[string]interface{}{
		"field1":11,
	}
	//sort => optional, if empty then use default order of index
	order_by:=[][]string{
		{"time","0"}, //0: asc
		{"field1","1"}, //1: desc
	}
	//select => optional => if empty then (select *)
	//offset => optional, if empty default =0
	offset:=int64(0)
	//limit => optional, if empty default =1000
	limit:=int64(500)
	select_field:=[]string{"time","field1"}
	//////////
	rows,err:=server.Pg.QueryMany("test",filter)
	//or
	rows,err:=server.Pg.QueryMany("test",filter,offset,limit)
	//or
	rows,err:=server.Pg.QueryMany("test",filter,offset,limit,order_by)
	//or
	rows,err:=server.Pg.QueryMany("test",where,offset,limit,order_by,select_field)
	//or 
	queryBuilder:=&pg.QueryBuilder{
		Filter   	where,//require
		Limit       limit,//optional
		Offset      offset,//optional
		OrderBy     order_by,//optional
		Select      select_field,//optional
	}
	rows,err:=server.Pg.QueryMany("test",queryBuilder)
	if err!=nil{
		list,_ := pgx.CollectRows(rows, pgx.RowToStructByName[product])
		println(len(list))
		for _,v:=range list{
			fmt.Println(v.Time,v.Field1,v.Field2,v.V2)
		}
	}
	
}

