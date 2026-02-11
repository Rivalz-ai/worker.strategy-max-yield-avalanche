package influx

import (
	"context"

	influxdb2 "github.com/influxdata/influxdb-client-go/v2"
	"github.com/influxdata/influxdb-client-go/v2/api"
	"github.com/influxdata/influxdb-client-go/v2/api/write"
)

type Measurement struct {
	DB          *Influxdb
	Measurement string
	Bucket      string
}

func NewMeasurement(db *Influxdb, name, bucket string) *Measurement {
	return &Measurement{
		DB:          db,
		Measurement: name,
		Bucket:      bucket,
	}
}

func (ih *Measurement) Write(point *write.Point) {
	writeAPI := ih.DB.getWrite(ih.Bucket)
	writeAPI.WritePoint(point)
}

func (ih *Measurement) WriteBlocking(ctx context.Context, point ...*write.Point) error {
	writeAPI := ih.DB.getWriteAPIBlocking(ih.Bucket)
	return writeAPI.WritePoint(ctx, point...)
}

func (ih *Measurement) Query(ctx context.Context, query string) (*api.QueryTableResult, error) {
	queryAPI := ih.DB.getQueryAPI()
	return queryAPI.Query(ctx, query)
}

func (ih *Measurement) QueryRaw(ctx context.Context, query string) (string, error) {
	queryAPI := ih.DB.getQueryAPI()
	return queryAPI.QueryRaw(ctx, query, influxdb2.DefaultDialect())
}

func (ih *Measurement) Flush() {
	if ih.DB.writeAPI != nil {
		ih.DB.writeAPI.Flush()
	}
}
