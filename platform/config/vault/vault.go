package vault

import (
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	e "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/error"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	"github.com/hashicorp/vault/api"
	"github.com/joho/godotenv"
)

type Vault struct {
	host        string
	port        string
	username    string
	password    string
	token       string
	root_path   string
	servicename string
	client      *api.Client
}

func (v *Vault) Initial(service_name string, args ...string) {
	err := godotenv.Load(os.ExpandEnv("/config/.env"))
	if err != nil {
		err := godotenv.Load(os.ExpandEnv(".env"))
		if err != nil {
			panic(err)
		}
	}
	//check KEY_STORE
	dir := "secret/data/"
	if os.Getenv("KEY_STORE_HOST") == "" {
		log.ErrorF("KEY_STORE_HOST is empty", "KEY_STORE_HOST")
	}
	if os.Getenv("KEY_STORE_USER") == "" {
		log.ErrorF("KEY_STORE_USER is empty", "KEY_STORE_USER")
	}
	if os.Getenv("KEY_STORE_PASSWORD") == "" {
		log.ErrorF("KEY_STORE_USER is empty", "KEY_STORE_PASSWORD")
	}
	if os.Getenv("KEY_STORE_DIR") != "" {
		dir = os.Getenv("KEY_STORE_DIR")
	}
	host := os.Getenv("KEY_STORE_HOST")
	port := os.Getenv("KEY_STORE_PORT")
	user := os.Getenv("KEY_STORE_USER")
	pass := os.Getenv("KEY_STORE_PASSWORD")

	//
	if host == "" {
		log.ErrorF("VAULT Host is empty", "VAULT_HOST_EMPTY")
	}
	if port == "" {
		port = "8200"
	}
	if user == "" {
		log.ErrorF("VAULT User is empty", "VAULT_USER_EMPTY")
	}
	if pass == "" {
		log.ErrorF("VAULT Password is empty", "VAULT_PASSWORD_EMPTY")
	}
	v.host = host
	v.port = port
	v.username = user
	v.password = pass
	v.servicename = service_name
	//
	tr := &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
	}
	var httpClient = &http.Client{
		Timeout:   10 * time.Second,
		Transport: tr,
	}
	vaultAddr := fmt.Sprintf("%s:%s", v.host, v.port)
	client, err := api.NewClient(&api.Config{Address: vaultAddr, HttpClient: httpClient})
	if err != nil {
		panic("CAN NOT CONNECT VAULT: " + err.Error())
		log.ErrorF(err.Error(), "VAULT_ERROR")
	}
	options := map[string]interface{}{
		"password": v.password,
	}
	path := fmt.Sprintf("auth/userpass/login/%s", v.username)
	secret, err := client.Logical().Write(path, options)
	if err != nil {
		panic("CAN NOT CONNECT VAULT: " + err.Error())
		log.ErrorF(err.Error(), "VAULT_ERROR")
	}
	v.token = secret.Auth.ClientToken
	client.SetToken(v.token)
	v.client = client
	//

	//
	if len(args) > 0 {
		v.root_path = args[0]
	} else {
		v.root_path = dir
		//v.root_path = "kv/data/"
	}
	if utils.Right(v.root_path, 1) != "/" {
		v.root_path += "/"
	}
	log.Info(fmt.Sprintf("%s %s %s %s: %s", "VAULT server ", v.host, " root path: ", v.root_path, " connected"), "INITIATION")
}
func (v *Vault) InitialByToken(host, port, token string, service_name string, args ...string) {
	if host == "" {
		log.ErrorF("VAULT Host not found", "VAULT_HOST_EMPTY")
	}
	if port == "" {
		port = "8200"
	}
	v.host = host
	v.port = port
	v.token = token
	v.servicename = service_name
	//
	var httpClient = &http.Client{
		Timeout: 10 * time.Second,
	}
	vaultAddr := net.JoinHostPort(v.host, v.port)
	client, err := api.NewClient(&api.Config{Address: vaultAddr, HttpClient: httpClient})
	if err != nil {
		panic("CAN NOT CONNECT VAULT: " + err.Error())
		log.ErrorF(err.Error(), "VAULT_ERROR")
	}
	client.SetToken(token)
	v.client = client
	//
	if len(args) > 0 {
		v.root_path = args[0]
	} else {
		v.root_path = "secret/data/"
		//v.root_path = "kv/data/"
	}
	if utils.Right(v.root_path, 1) != "/" {
		v.root_path += "/"
	}
	log.Info(fmt.Sprintf("%s %s %s %s: %s", "VAULT server ", v.host, " root path: ", v.root_path, " connected"), "INITIATION")
}
func (v *Vault) ReadVAR(path string) string {
	if path == "" {
		log.Error("ENV path is empty", "VAULT_ERROR")
	}
	//fmt.Println(v.root_path)
	arr := utils.Explode(path, "/")
	var_name := arr[len(arr)-1]
	folder := strings.Join(arr[:len(arr)-1], "/")
	data, err := v.client.Logical().Read(fmt.Sprintf("%s%s", v.root_path, folder))
	if err != nil {
		log.Warn(err.Error(), "VAULT_READ_VAR")
		return ""
	}
	//fmt.Printf("data %+v\r\n",data)
	if data == nil {
		log.Warn(fmt.Sprintf("%s not found", path), "VAULT_READ_VAR")
		return ""
	}
	for k, v := range data.Data {
		if k == var_name {
			return utils.ItoString(v)
		}
	}
	return ""
}

func (v *Vault) ReadPath(path string) map[string]interface{} {
	if path == "" {
		log.Error("ENV path is empty", "VAULT_ERROR")
	}

	data, err := v.client.Logical().Read(fmt.Sprintf("%s%s", v.root_path, path))
	if err != nil {
		log.Warn(err.Error(), "VAULT_ERROR")
		return nil
	}

	if data == nil {
		log.Warn(fmt.Sprintf("%s not found", path), "VAULT_ERROR")
		return nil
	}

	return data.Data
}

func (v *Vault) ReadVARDefault(path, defaultValue string) string {
	if path == "" {
		log.Error("ENV path is empty", "VAULT_ERROR")
	}
	//fmt.Println(v.root_path)
	arr := utils.Explode(path, "/")
	var_name := arr[len(arr)-1]
	folder := strings.Join(arr[:len(arr)-1], "/")
	data, err := v.client.Logical().Read(fmt.Sprintf("%s%s", v.root_path, folder))
	if err != nil {
		log.Warn(err.Error(), "VAULT_ERROR")
		return defaultValue
	}
	//fmt.Printf("data %+v\r\n",data)
	if data == nil {
		log.Warn(fmt.Sprintf("%s not found", path), "VAULT_ERROR")
		return defaultValue
	}
	for k, v := range data.Data {
		if k == var_name {
			return utils.ItoString(v)
		}
	}
	return defaultValue
}
func (v *Vault) CheckPathExist(path string) (bool, *e.Error) {
	if path == "" {
		return false, nil
	}
	data, err := v.client.Logical().List(fmt.Sprintf("%s%s", v.root_path, path))
	if err != nil {
		return false, e.NewErr(err, "VAULT_CHECK_PATH", path)
	}
	if data == nil {
		return false, nil
	}
	if data.Data == nil {
		return false, nil
	}
	return true, nil
}
func (v *Vault) CheckItemExist(path string) (bool, *e.Error) {
	if path == "" {
		return false, nil
	}
	arr := utils.Explode(path, "/")
	item := arr[len(arr)-1]
	path = strings.Join(arr[:len(arr)-1], "/")
	data, err := v.client.Logical().List(fmt.Sprintf("%s%s", v.root_path, path))
	if err != nil {
		return false, e.NewErr(err, "VAULT_CHECK_PATH", path)
	}
	if data == nil {
		return false, nil
	}
	if data.Data == nil {
		return false, nil
	}
	m, err := utils.ItoSliceString(data.Data["keys"])
	if err != nil {
		return false, nil
	}
	for _, k := range m {
		if k == item {
			return true, nil
		}
	}
	return false, nil
}
func (v *Vault) ListItemByPath(path string) []string {
	if path == "" {
		log.Error("ENV path is empty", "VAULT_ERROR")
	}
	data, err := v.client.Logical().List(fmt.Sprintf("%s%s", v.root_path, path))
	if err != nil {
		log.Error(err.Error(), "VAULT_LIST")
		return nil
	}
	if data == nil {
		log.Error(fmt.Sprintf("%s not found", path), "VAULT_LIST")
		return nil
	}
	if data.Data == nil {
		log.Error(fmt.Sprintf("%s not found", path), "VAULT_LIST")
		return nil
	}
	if !utils.MapI_contains(data.Data, "keys") {
		log.Error(fmt.Sprintf("%s not found", path), "VAULT_CHECK_KEY")
		return nil
	}
	res, err := utils.ItoSliceString(data.Data["keys"])
	if err != nil {
		log.Error(err.Error(), "CONVERT_INTERFACE_TO_ARRAY", data)
		return nil
	}
	return res
}
func (v *Vault) SetServiceName(service_name string) {
	v.servicename = service_name
}
func (v *Vault) GetServiceName() string {
	return v.servicename
}
func (v *Vault) GetClient() *api.Client {
	return v.client
}
