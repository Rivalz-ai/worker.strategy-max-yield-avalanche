package influx

import (
	"context"
	"net"
	"net/http"
	"time"

	influxdb2 "github.com/influxdata/influxdb-client-go/v2"
	"github.com/influxdata/influxdb-client-go/v2/api"
)

type Influxdb struct {
	opts             *Options
	client           influxdb2.Client
	writeAPIBlocking api.WriteAPIBlocking
	writeAPI         api.WriteAPI
	queryAPI         api.QueryAPI
}

func MapToDBConfig(m map[string]string) *Options {
	return DefaultOptions().SetServerURL(m["SERVER_URL"]).SetAuthToken(m["TOKEN"]).SetOrg(m["ORG_NAME"])
}

func NewClient(opts *Options) (*Influxdb, error) {
	httpClient := &http.Client{
		Timeout: time.Second * 100,
		Transport: &http.Transport{
			DialContext: (&net.Dialer{
				Timeout: 30 * time.Second,
			}).DialContext,
			TLSHandshakeTimeout: 30 * time.Second,
			MaxIdleConns:        100,
			MaxIdleConnsPerHost: 100,
			IdleConnTimeout:     90 * time.Second,
		},
	}
	options := influxdb2.DefaultOptions().SetBatchSize(5000).SetUseGZip(true).SetHTTPClient(httpClient)
	influxClient := influxdb2.NewClientWithOptions(opts.ServerUrl, opts.Token, options)
	_, err := influxClient.Health(context.TODO())
	if err != nil {
		return nil, err
	}

	return &Influxdb{
		opts:   opts,
		client: influxClient,
	}, nil
}

func (ih *Influxdb) getWriteAPIBlocking(bucket string) api.WriteAPIBlocking {
	if ih.writeAPIBlocking == nil {
		ih.writeAPIBlocking = ih.client.WriteAPIBlocking(ih.opts.OrgName, bucket)
	}

	return ih.writeAPIBlocking
}

func (ih *Influxdb) getWrite(bucket string) api.WriteAPI {
	if ih.writeAPI == nil {
		ih.writeAPI = ih.client.WriteAPI(ih.opts.OrgName, bucket)
	}

	return ih.writeAPI
}

func (ih *Influxdb) getQueryAPI() api.QueryAPI {
	if ih.queryAPI == nil {
		ih.queryAPI = ih.client.QueryAPI(ih.opts.OrgName)
	}

	return ih.queryAPI
}

func (ih *Influxdb) Close() {
	ih.client.Close()
}
