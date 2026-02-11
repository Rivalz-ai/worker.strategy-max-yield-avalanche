package elasticsearch

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/pkg/errors"

	e "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/error"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/config/vault"
	es_config "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/elasticsearch/config"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	"github.com/elastic/go-elasticsearch/v8"
	"github.com/elastic/go-elasticsearch/v8/esapi"
	"github.com/elastic/go-elasticsearch/v8/esutil"
)

var (
	ErrUpdatedItemNotFound = errors.New("Updated item not found")
)

type ElasticSearch struct {
	Client      *elasticsearch.Client
	Config      *vault.Vault
	indexPrefix string
	numWorkers  int
}

func (es *ElasticSearch) Initial(config *vault.Vault) *e.Error {
	if es.Config == nil {
		es.Config = config
	}
	//
	service_name := config.GetServiceName()
	service_config_path := strings.ReplaceAll(service_name, ".", "/")
	local_config_path := fmt.Sprintf("%s/%s", service_config_path, "elasticsearch")
	var err *e.Error
	es.Client, err = NewElasticSearchClient(config, local_config_path)
	if err == nil {
		globalConfig := es_config.GetConfig(config, "elasticsearch")
		es.indexPrefix = globalConfig["INDEX_PREFIX"]
		num_worker := 10 //default - goroutine
		if globalConfig["NUM_WORKER_INSERT_MANY"] != "" {
			num_worker = utils.StringToInt(globalConfig["NUM_WORKER_INSERT_MANY"])
		}
		if num_worker < 0 {
			num_worker = 10
		}
		es.numWorkers = num_worker
	}
	return err
}

//insert
/*
Return:
-string: new id inserted
-bool:
	-true: doc exists, updated
	-false: doc not exists, inserted
- Error:
	-Nil: success
	-!=nil: Error
*/
func (es *ElasticSearch) Insert(index string, doc interface{}, args ...interface{}) (string, bool, *e.Error) {
	//
	id := ""
	doc_str := ""
	_type := utils.Type(doc)
	//
	switch _type {
	case "map":
		m, err := utils.ItoDictionary(doc)
		if err != nil {
			return "", false, e.New(err.Error(), "CONVERT_INTERFACE_TO_MAP")
		}
		if m["_id"] != nil {
			id = utils.ItoString(m["_id"])
			delete(m, "_id") //remove _id field
		}
		doc_str, err = utils.MapToJSON(m)
		if err != nil {
			return "", false, e.New(err.Error(), "CONVERT_MAP_TO_JSON")
		}
	case "struct":
		m, err := utils.StructToMap(doc)
		if err != nil {
			return "", false, e.New(err.Error(), "CONVERT_STRUCT_TO_MAP")
		}
		if m["_id"] != nil {
			id = utils.ItoString(m["_id"])
			delete(m, "_id") //remove _id field
		}
		doc_str, err = utils.MapToJSON(m)
		if err != nil {
			return "", false, e.New(err.Error(), "CONVERT_MAP_TO_JSON")
		}
	case "string":
		doc_str = utils.ItoString(doc)
		if !json.Valid([]byte(doc_str)) {
			return "", false, e.New("Invalid JSON String: "+doc_str, "JSON_INVALID")
		}
	default:
		return "", false, e.New("type of Doc["+_type+"] not support, only map,struct,string was accept", "DOC_TYPE_NOT_SUPPORT")
	}
	//
	//insert with id
	req := esapi.IndexRequest{
		Index: es.indexPrefix + index,
		Body:  strings.NewReader(doc_str),
	}
	if len(args) > 0 { //add Id to Doc
		//
		_type := utils.Type(args[0])
		if !(_type == "int" || _type == "string") {
			return "", false, e.New("type of Id["+_type+"] not support, only int,string was accept", "ID_TYPE_NOT_SUPPORT")
		}
		id = utils.ItoString(args[0])
	}
	if id != "" {
		req.DocumentID = id
	}
	resp, err := req.Do(context.Background(), es.Client)
	//
	if err != nil {
		return "", false, e.New(err.Error(), "INSERT_ERROR")
	}
	defer resp.Body.Close()
	status := resp.StatusCode
	msg_resp := ""
	if id == "" {
		m := make(map[string]interface{})
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return "", false, e.New(err.Error(), "INSERT_ERROR")
		}
		msg_resp = string(body)
		err = json.Unmarshal(body, &m)
		if err != nil {
			return "", false, e.New(err.Error(), "INSERT_ERROR")
		}
		id = utils.ItoString(m["_id"])
	}
	if status == 200 { //updated
		return id, true, nil
	} else if status == 201 { //create new
		return id, false, nil
	}
	//
	return "", false, e.New("Code: "+utils.ItoString(status)+", Resp: "+msg_resp, "ERROR_CODE")
}

//insert many
/*
Return:
- map[string]bool: new id list , if len return = len data => success all, else has error some documents
	key: id of doc was inserted/updated
	value:
	   true: doc exist update
	   false: insert
- Error:
	-Nil: success
	-!=nil: Error
*/
func (es *ElasticSearch) InsertMany(index string, data interface{}) (map[string]bool, *e.Error) {
	bulk, err := esutil.NewBulkIndexer(esutil.BulkIndexerConfig{
		Index:         es.indexPrefix + index, // The default index name
		Client:        es.Client,              // The Elasticsearch client
		NumWorkers:    es.numWorkers,          // The number of worker goroutines
		FlushBytes:    5000000,                // The flush threshold in bytes
		FlushInterval: 30 * time.Second,       // The periodic flush interval
	})
	if err != nil {
		return nil, e.New(err.Error(), "CREATE_EALSTIC_BULK")
	}
	mutex := new(sync.Mutex)
	result := map[string]bool{}
	if utils.Type(data) == "array" {
		docs, _ := utils.ItoSlice(data)
		for _, doc := range docs {
			id := ""
			_type := utils.Type(doc)
			doc_str := ""
			switch _type {
			case "map":
				m, err := utils.ItoDictionary(doc)
				if err != nil {
					log.Error(err.Error(), "CONVERT_INTERFACE_TO_MAP")
					continue
				}
				if m["_id"] != nil {
					id = utils.ItoString(m["_id"])
					delete(m, "_id") //remove _id field
				}
				doc_str, err = utils.MapToJSON(m)
				if err != nil {
					log.Error(err.Error(), "CONVERT_MAP_TO_JSON")
					continue
				}
			case "struct":
				m, err := utils.StructToMap(doc)
				if err != nil {
					log.Error(err.Error(), "CONVERT_STRUCT_TO_MAP")
					continue
				}
				if m["_id"] != nil {
					id = utils.ItoString(m["_id"])
					delete(m, "_id") //remove _id field
				}
				doc_str, err = utils.MapToJSON(m)
				if err != nil {
					log.Error(err.Error(), "CONVERT_MAP_TO_JSON")
					continue
				}

			default:
				log.Error("type of Doc["+_type+"] not support, only map,struct,string was accept", "DOC_TYPE_NOT_SUPPORT")
				continue
			}
			err = bulk.Add(
				context.Background(),
				esutil.BulkIndexerItem{
					Action:     "index",
					DocumentID: id,
					Body:       strings.NewReader(doc_str),
					OnSuccess: func(
						ctx context.Context,
						item esutil.BulkIndexerItem,
						res esutil.BulkIndexerResponseItem,
					) {
						mutex.Lock()
						defer mutex.Unlock()

						switch res.Status {
						case 201:
							result[item.DocumentID] = false
						case 200:
							if res.Result == "updated" {
								result[item.DocumentID] = true
							} else { //inserted
								result[item.DocumentID] = false
							}
						default:
							log.Error(fmt.Sprintf("Status Code: %v; %s", utils.ItoString(res.Status), err.Error()), "INSERT_DOC")
						}
					},
					OnFailure: func(
						ctx context.Context,
						item esutil.BulkIndexerItem,
						res esutil.BulkIndexerResponseItem, err error,
					) {
						/*if err != nil {
							log.Printf("ERROR: %s", err)
						} else {
							log.Printf("ERROR: %s: %s", res.Error.Type, res.Error.Reason)
						}*/
						log.Error(err.Error(), "INSERT_DOC")
					},
				},
			)
			if err != nil {
				log.Error(err.Error(), "INSERT_DOC")
			}
		}
		/*}else if utils.Type(data)=="string" {
		/*doc_str:=utils.ItoString(doc)
		if !json.Valid([]byte(doc_str)){
			return "",false,e.New("Invalid JSON String: "+doc_str,"JSON_INVALID")
		}*/
	} else {
		return nil, e.New("type of docs not support, only map,struct,string was accept", "DOC_TYPE_NOT_SUPPORT")
	}
	// Close the indexer channel and flush remaining items
	if err := bulk.Close(context.Background()); err != nil {
		return nil, e.New(err.Error(), "CLOSE_INSERT_MANY")
	}
	// Report the indexer statistics
	//
	/*
		stats := bulk.Stats()
		if stats.NumFailed > 0 {
			fmt.Printf("Indexed [%d] documents with [%d] errors", stats.NumFlushed, stats.NumFailed)
			return doc_ids,nil
		} else {
			fmt.Printf("Successfully indexed [%d] documents", stats.NumFlushed)
			return doc_ids,nil
		}
	*/
	//
	return result, nil
}

// Find document by ID
func (es *ElasticSearch) FindByID(index string, id string) (map[string]interface{}, *e.Error) {
	resp, err := es.Client.Get(es.indexPrefix+index, id)
	if err != nil {
		return nil, e.New(err.Error(), "EXCUTE_ES_GET_FUNC")
	}
	defer resp.Body.Close()
	status := resp.StatusCode
	if status == 200 {
		m := make(map[string]interface{})
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return nil, e.New(err.Error(), "FIND_BY_ID_ERROR")
		}
		err = json.Unmarshal(body, &m)
		if err != nil {
			return nil, e.New(err.Error(), "FIND_BY_ID_ERROR")
		}
		if m["_source"] != nil {
			res, err := utils.ItoDictionary(m["_source"])
			if err != nil {
				return nil, e.New(err.Error(), "FIND_BY_ID_CONVERT_RESULT")
			}
			return res, nil
		}
		return nil, nil
	} else if status == 404 { //not found
		return nil, nil
	}
	return nil, e.New("Code: "+utils.ItoString(status), "ERROR_CODE")
}

// check document exist
func (es *ElasticSearch) Exists(index string, id string) (bool, *e.Error) {
	resp, err := es.Client.Exists(es.indexPrefix+index, id)
	if err != nil {
		return false, e.New(err.Error(), "EXCUTE_ES_EXISTS_FUNC")
	}
	defer resp.Body.Close()
	status := resp.StatusCode
	if status == 200 {
		return true, nil
	} else if status == 404 {
		return false, nil
	}
	return false, e.New("Code: "+utils.ItoString(status), "ERROR_CODE")
}

//
//Find document by ID
/*
ex: query = `{"query": {"match_all" : {}},"size": 2}`
*/
func (es *ElasticSearch) Search(index string, query string) ([]interface{}, int, *e.Error) {
	var b strings.Builder
	var buf bytes.Buffer
	b.WriteString(query)
	body := strings.NewReader(b.String())
	//valid json format
	if err := json.NewEncoder(&buf).Encode(body); err != nil {
		return nil, 0, e.New(err.Error(), "SEARCH_VALID_QUERY_JSON")
	}
	resp, err := es.Client.Search(
		//client.Search.WithContext(ctx),
		es.Client.Search.WithIndex(es.indexPrefix+index),
		es.Client.Search.WithBody(body),
		//client.Search.WithTrackTotalHits(true),
		es.Client.Search.WithPretty(),
	)
	if err != nil {
		return nil, 0, e.New(err.Error(), "EXCUTE_ES_SEARCH_FUNC")
	}
	defer resp.Body.Close()
	//fmt.Printf("%+v\r\n",resp)
	status := resp.StatusCode
	if status == 200 {
		m := make(map[string]interface{})
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return nil, 0, e.New(err.Error(), "SEARCH_READ_BODY_ERROR")
		}
		err = json.Unmarshal(body, &m)
		if err != nil {
			return nil, 0, e.New(err.Error(), "SEARCH_UNMARSHAL_ERROR")
		}
		if m["hits"] != nil {
			hits, err := utils.ItoDictionary(m["hits"])
			if err != nil {
				return nil, 0, e.New(err.Error(), "SEARCH_CONVERT_RESULT")
			}
			total := 0
			if hits["total"] != nil {
				total_obj, err := utils.ItoDictionary(hits["total"])
				if err != nil {
					return nil, 0, e.New(err.Error(), "SEARCH_CONVERT_RESULT")
				}
				if total_obj["value"] != nil {
					total = utils.ItoInt(total_obj["value"])
				}
			}
			res, err := utils.ItoSlice(hits["hits"])
			if err != nil {
				return nil, 0, e.New(err.Error(), "SEARCH_CONVERT_RESULT")
			}
			return res, total, nil
		}
		return nil, 0, e.New("Not found Hits element in result", "NOT_FOUND_HITS")
	} else if status == 404 { //not found
		return nil, 0, nil
	}
	return nil, 0, e.New("Code: "+utils.ItoString(status), "ERROR_CODE")
}

// delete document
func (es *ElasticSearch) DeleteByID(index string, id string) (bool, *e.Error) {
	resp, err := es.Client.Delete(es.indexPrefix+index, id)
	if err != nil {
		return false, e.New(err.Error(), "EXCUTE_ES_DELETE_FUNC")
	}
	defer resp.Body.Close()
	status := resp.StatusCode
	if status == 200 {
		return true, nil
	} else if status == 404 {
		return false, nil
	}
	return false, e.New("Code: "+utils.ItoString(status), "ERROR_CODE")
}

// delete by query
func (es *ElasticSearch) DeleteByQuery(index string, query string) (int, *e.Error) {
	var b strings.Builder
	var buf bytes.Buffer
	b.WriteString(query)
	body := strings.NewReader(b.String())
	//valid json format
	if err := json.NewEncoder(&buf).Encode(body); err != nil {
		return 0, e.New(err.Error(), "SEARCH_VALID_QUERY_JSON")
	}
	// DeleteByQuery request
	resp, err := es.Client.DeleteByQuery([]string{es.indexPrefix + index}, body)
	if err != nil {
		return 0, e.New(err.Error(), "EXCUTE_ES_DELETEBYQUERY_FUNC")
	}
	defer resp.Body.Close()
	status := resp.StatusCode
	if status == 200 {
		m := make(map[string]interface{})
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return 0, e.New(err.Error(), "DELETE_READ_BODY_ERROR")
		}
		err = json.Unmarshal(body, &m)
		if err != nil {
			return 0, e.New(err.Error(), "DELETE_UNMARSHAL_ERROR")
		}
		if m["deleted"] != nil {
			return utils.ItoInt(m["deleted"]), nil
		}
		return 0, e.New("Not found deleted element in result", "NOT_FOUND_DELETED")
	} else if status == 404 { //not found
		return 0, nil
	}
	return 0, e.New("Code: "+utils.ItoString(status), "ERROR_CODE")
}

func (es *ElasticSearch) UpdateByQuery(index string, query string) (int, *e.Error) {
	var b strings.Builder
	var buf bytes.Buffer
	b.WriteString(query)
	body := strings.NewReader(b.String())
	//valid json format
	if err := json.NewEncoder(&buf).Encode(body); err != nil {
		return 0, e.New(err.Error(), "UPDATEBYQUERY_JSON_QUERY_INVALID")
	}
	// UpdateByQuery request
	resp, err := es.Client.UpdateByQuery(
		[]string{es.indexPrefix + index},
		es.Client.UpdateByQuery.WithBody(body),
	)
	if err != nil {
		return 0, e.New(err.Error(), "EXECUTE_ES_UPDATEBYQUERY_FUNC")
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case 200:
		m := make(map[string]interface{})
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return 0, e.New(err.Error(), "UPDATE_READ_BODY_ERROR")
		}
		err = json.Unmarshal(body, &m)
		if err != nil {
			return 0, e.New(err.Error(), "UPDATE_UNMARSHAL_ERROR")
		}
		if m["updated"] != nil {
			return utils.ItoInt(m["updated"]), nil
		}
		return 0, e.New(ErrUpdatedItemNotFound.Error(), "NOT_FOUND_UPDATED")
	case 404:
		return 0, nil
	default:
		return 0, e.New(fmt.Sprintf("Code: %v", resp.StatusCode), "ERROR_CODE")
	}
}

func NewElasticSearchClient(vault *vault.Vault, args ...string) (*elasticsearch.Client, *e.Error) {
	//
	config_path := ""
	if len(args) > 0 {
		config_path = utils.ItoString(args[0])
	}
	globalConfig := es_config.GetConfig(vault, "elasticsearch")
	localConfig := es_config.GetConfig(vault, config_path)
	config := es_config.MergeConfig(globalConfig, localConfig)
	if config["HOST"] == "" {
		return nil, e.New("HOST_IS_EMPTY", "INIT_ELASTICSEARCH")
	}
	addrs := utils.Explode(config["HOST"], ",")
	log.Info(fmt.Sprintf("Initialing ElasticSearch: %s", config["HOST"]))
	if len(addrs) == 0 {
		return nil, e.New("ElasticSearch host not found", "INIT_ELASTICSEARCH")
	} else {
		if addrs[0] == "" {
			return nil, e.New("ElasticSearch host not found", "INIT_ELASTICSEARCH")
		}
	}
	max_idle_conn := 10 //10 conn idle
	time_out := 30      //second
	if config["MAX_IDLE_CONN"] != "" {
		max_idle_conn = utils.ItoInt(config["MAX_IDLE_CONN"])
	}
	if max_idle_conn < 0 {
		max_idle_conn = 10
	}
	if config["TIME_OUT"] != "" {
		time_out = utils.ItoInt(config["TIME_OUT"])
	}
	if time_out < 0 {
		time_out = 30
	}
	//read CERT from Vault
	cert := vault.ReadVAR("cert/CERT")
	cert_local := config["CERT"]
	if cert_local != "" { //overwrite cert
		cert = cert_local
	}
	rootCAs, _ := x509.SystemCertPool()
	if rootCAs == nil {
		rootCAs = x509.NewCertPool()
	}
	tls_cfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    rootCAs,
	}
	if cert == "" { //self cert
		insecure := flag.Bool("insecure-ssl", false, "Accept/Ignore all server SSL certificates")
		tls_cfg.InsecureSkipVerify = *insecure
	} else { //CA cert
		// add our cert to the system pool
		rootCAs.AppendCertsFromPEM([]byte(cert))
	}
	cfg := elasticsearch.Config{
		Addresses: addrs,
		Username:  config["USERNAME"],
		Password:  config["PASSWORD"],
		Transport: &http.Transport{
			MaxIdleConnsPerHost:   max_idle_conn,
			ResponseHeaderTimeout: time.Second,
			DialContext:           (&net.Dialer{Timeout: time.Duration(time_out) * time.Second}).DialContext,
		},
	}
	if config["USE_SSL"] == "true" {
		if tpt, ok := cfg.Transport.(*http.Transport); ok {
			tpt.TLSClientConfig = tls_cfg
		}
		//cfg.Transport.TLSClientConfig=tls_cfg
	}

	client, err := elasticsearch.NewClient(cfg)
	if err != nil {
		return nil, e.NewErr(err)
	}
	log.Info(fmt.Sprintf("ElasticSearch: %s %s", config["HOST"], " connected"))
	return client, nil
}
