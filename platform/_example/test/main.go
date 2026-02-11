package main

import (
	"fmt"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/jwt"
)

func main() {

	key := "@9!x9*sKh#?-3ge[7X3_TFfa(52e$t.^"
	session_id := "1231231311"
	user_id := "63e0a0943f1f02ad5ab144af"
	role_id := "2"
	username := "lamnguyen"
	email := "lamnguyen@gmail.com"
	expired := 3000
	token_type := "refresh"
	tkn, err := jwt.GenerateJWTToken(key, session_id, user_id, username, email, role_id, token_type, expired)
	fmt.Println(err)
	fmt.Println(tkn)
	/*tkn_string:="eyJhbGciOiJIUzUxMiIsInR5cCI6IkpXVCJ9.eyJ1c2VyaWQiOiIxIiwicm9sZWlkIjoiMiIsInVzZXJuYW1lIjoic29uaG9hbmciLCJlbWFpbCI6InN1aG9hbmdzb25AZ21haWwuY29tIiwiaXNzIjoiR29vbm1hLmNvbSIsImV4cCI6MTY2NjUwMjA2MH0.JtuQAnTBAqs4IsBBsGfrY8peuo8YYMLQreHe4v4HOK8Uq-H2omNrzdNV0T_ddFRfq7-V8-l6UKawJD2hdSSLKA"
	claim,err:=jwt.VerifyJWTToken(key,tkn_string)
	fmt.Println(err)
	fmt.Printf("%+v",claim)*/
}
