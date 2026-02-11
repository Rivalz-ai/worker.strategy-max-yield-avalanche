package mongo

import (
	"context"
	"errors"
	"os"
	"time"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db/mongo/status"
	"go.elastic.co/apm/module/apmmongo/v2"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/readpref"
)

func NewClient(conf Configuration) *Client {
	return &Client{
		Config: &conf,
	}
}

func (c *Client) Connect() error {
	// setup default config
	hostname, _ := os.Hostname()
	heartBeat := 15 * time.Second
	maxIdle := 180 * time.Second
	socketTimeout := 60 * time.Second
	connectTimeout := 60 * time.Second
	serverSelectTimeout := 60 * time.Second
	min := uint64(2)
	//retryWrites := false

	// setup options
	opt := &options.ClientOptions{
		AppName: &hostname,
		//RetryWrites: &retryWrites,
		Auth: &options.Credential{
			AuthMechanism: "SCRAM-SHA-256", //c.Config.AuthMechanism,
			AuthSource:    c.Config.AuthDB,
			Username:      c.Config.Username,
			Password:      c.Config.Password,
		},
		ConnectTimeout:         &connectTimeout,
		HeartbeatInterval:      &heartBeat,
		MaxConnIdleTime:        &maxIdle,
		MinPoolSize:            &min,
		ServerSelectionTimeout: &serverSelectTimeout,
		SocketTimeout:          &socketTimeout,
	}

	if c.isEnableAPM {
		opt.SetMonitor(apmmongo.CommandMonitor())
	}

	opt.ApplyURI(c.Config.Host)
	if c.Config.SecondaryPreferred {
		opt.ReadPreference = readpref.SecondaryPreferred()
	}
	//NewClient from mongo-driver not by sdk
	Client, err := mongo.NewClient(opt)
	if err != nil {
		panic("DB Error: " + err.Error())
		return err
	}
	err = Client.Connect(context.TODO())
	if err != nil {
		panic("DB Error: " + err.Error())
		return err
	}
	//
	err_db := Client.Ping(context.TODO(), nil)
	if err_db != nil {
		panic("MongoDB Connection Error: " + err_db.Error())
		return err
	}
	c.c = Client
	database := Client.Database(c.Config.DatabaseName)
	//check if database is not exist then panic

	// try to test write & log connection
	if c.Config.DoHealthCheck {
		inst := Collection{
			ColName:        "_db_connection",
			TemplateObject: bson.M{},
		}
		inst.ApplyDatabase(database)
		go inst.CreateIndex(
			bson.D{{"created_time", 1}},
			&options.IndexOptions{
				Background: &t,
				ExpireAfterSeconds: func() *int32 {
					var s int32 = 86400
					return &s
				}(),
				Name: func() *string {
					n := "expire_after_1_day"
					return &n
				}(),
			})
		testResult := inst.Create(nil, bson.M{
			"host": hostname,
			"time": time.Now(),
		})

		if testResult.Status != status.DBStatus.Ok {
			return errors.New(testResult.Status + " / " + testResult.ErrorCode + " => " + testResult.Message)
		}
	}

	// on connected
	if c.OnConnected != nil {
		return c.OnConnected(database)
	}

	return nil
}

func (c *Client) Disconnect() error {
	if c.c == nil {
		return errors.New("connection has not been established")
	}
	return c.c.Disconnect(context.TODO())
}
