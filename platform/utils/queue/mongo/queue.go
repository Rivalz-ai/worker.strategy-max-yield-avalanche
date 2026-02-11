package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	e "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/error"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/config/vault"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db/mongo"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/db/mongo/status"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// UniqueConsumeFn ...
type UniqueConsumeFn = func(*UniqueQueueItem) error

// UniqueLock ...
type UniqueLock struct {
	UniqueKey     string    `json:"sortedKey,omitempty" bson:"sorted_key,omitempty"`
	UniqueIndexes *[]string `json:"sortedIndexes,omitempty" bson:"sorted_indexes,omitempty"`
	CurrentIndex  string    `json:"currentIndex,omitempty" bson:"current_index,omitempty"`
	ProcessBy     string    `json:"processBy,omitempty" bson:"process_by,omitempty"`
}

// UniqueQueueItem ...
type UniqueQueueItem struct {
	Data            interface{}         `json:"data,omitempty" bson:"data,omitempty"`
	ID              *primitive.ObjectID `json:"id,omitempty" bson:"_id,omitempty"`
	Log             *[]string           `json:"log,omitempty" bson:"log,omitempty"`
	ProcessBy       string              `json:"processBy,omitempty" bson:"process_by,omitempty"`
	ConsumerVersion string              `json:"consumerVersion,omitempty" bson:"consumer_version,omitempty"`
	LastFail        *time.Time          `json:"lastFail,omitempty" bson:"last_fail,omitempty"`
	ProcessTimeMS   int                 `json:"processTimeMS,omitempty" bson:"process_time_ms,omitempty"`
	CreatedTime     *time.Time          `json:"createdTime,omitempty" bson:"created_time,omitempty"`
	LastUpdatedTime *time.Time          `json:"lastUpdatedTime,omitempty" bson:"last_updated_time,omitempty"`
	Keys            *[]string           `json:"keys,omitempty" bson:"keys,omitempty"`
	UniqueKey       string              `json:"uniqueKey,omitempty" bson:"unique_key,omitempty"`
	Topic           string              `json:"topic,omitempty" bson:"topic,omitempty"`
	RepushCount     int                 `json:"repushCount,omitempty" bson:"repush_count,omitempty"`
}

// UniqueQueueConfiguration Configuration apply to sorted queue
type UniqueQueueConfiguration struct {
	// Sleep time of selector when can not pick new item in queue (queue is empty) default 500ms min100ms max 10000ms
	SelectorDelayEmptyQueueMS int

	// Size of log array. Default 5, min 1, max 20.
	LogSize int

	// Time that queue channel wait to retry (recover from error) an item. default 1000 min 100 max 10000
	WaitToRetryMS int

	// Number of channel that consume items. Default 50, min 1, max 100.
	ChannelCount int

	//  Number of SECONDS that queue used to clear processing item with older code version. Default 5 min, min 2 min, max 30 min.
	OldVersionTimeoutS int

	// Number of SECONDS that queue used to clear processing item with the same code version. Default 20 min, min 1 min, max 1 hour.
	CurVersionTimeoutS int

	ConsumedLogExpiredTimeSeconds int32

	QueueName    string
	ConsumedName string
	Version      string
}

// DBUniqueQueue ...
type DBUniqueQueue struct {
	servicePath string
	Name        string
	hostname    string
	vaultCfg    *vault.Vault
	dbconn      db.MongoDB
	queueDB     *mongo.Collection
	consumedDB  *mongo.Collection
	ready       bool
	connector   *DBUniqueQueueConnector
	channels    []*DBUniqueQueueChannel
	config      *UniqueQueueConfiguration
	consumer    UniqueConsumeFn
}

type App interface {
	GetServicePath() string
	GetConfig() *vault.Vault
}

// Init initializes the DBUniqueQueue with the provided App.
func (dbq *DBUniqueQueue) Init(app App) error {
	// Check if QueueName is provided
	if dbq.Name == "" {
		return errors.New("QueueName needs to be provided")
	}

	// Set servicePath and vaultCfg from the App
	dbq.servicePath = app.GetServicePath()
	dbq.vaultCfg = app.GetConfig()

	// Load configuration
	if err := dbq.loadConfig(); err != nil {
		return err
	}

	// Check if QueueName and ConsumedName are provided in the config
	if dbq.config.QueueName == "" {
		return errors.New("QueueName is required")
	}
	if dbq.config.ConsumedName == "" {
		return errors.New("ConsumedName is required")
	}

	// Initialize database connection with QueueName and ConsumedName collections
	cols := map[string]interface{}{
		dbq.config.QueueName:    &UniqueQueueItem{},
		dbq.config.ConsumedName: &UniqueQueueItem{},
	}
	if err := dbq.dbconn.Initial(dbq.vaultCfg, cols); err != nil {
		return err
	}

	// Set queueDB and consumedDB based on QueueName and ConsumedName collections
	dbq.queueDB = dbq.dbconn.Cols[dbq.config.QueueName]
	dbq.consumedDB = dbq.dbconn.Cols[dbq.config.ConsumedName]

	// Check if queueDB and consumedDB are defined in vault
	if dbq.queueDB == nil {
		return errors.New(fmt.Sprintf("%s needs to be defined in vault", dbq.config.QueueName))
	}
	if dbq.consumedDB == nil {
		return errors.New(fmt.Sprintf("%s needs to be defined in vault", dbq.config.ConsumedName))
	}

	// Create indexes for queueDB and consumedDB
	TRUE := true
	if err := dbq.queueDB.CreateIndex(bson.D{
		{Key: "process_by", Value: 1},
	}, &options.IndexOptions{}); err != nil {
		return err
	}
	if err := dbq.queueDB.CreateIndex(bson.D{
		{Key: "keys", Value: 1},
	}, &options.IndexOptions{}); err != nil {
		return err
	}
	if err := dbq.queueDB.CreateIndex(bson.D{
		{Key: "unique_key", Value: 1},
	}, &options.IndexOptions{
		Unique: &TRUE,
		Sparse: &TRUE,
	}); err != nil {
		return err
	}
	if err := dbq.consumedDB.CreateIndex(bson.D{
		{Key: "updated_time", Value: 1},
	}, &options.IndexOptions{
		ExpireAfterSeconds: &dbq.config.ConsumedLogExpiredTimeSeconds,
	}); err != nil {
		return err
	}

	// Set ready flag to true
	dbq.ready = true
	return nil
}

// SetConsumer ...
func (dbq *DBUniqueQueue) SetConsumer(consumer UniqueConsumeFn) {
	dbq.consumer = consumer
}

// StartConsume initializes the queue channels and starts the connectors for consuming queue items
func (dbq *DBUniqueQueue) StartConsume() {
	// Check if the database is ready
	if !dbq.ready {
		panic("Require to init db before using queue.")
	}

	// Initialize channels slice
	dbq.channels = []*DBUniqueQueueChannel{}

	// Get the hostname
	hostname, err := os.Hostname()
	if err != nil {
		hostname = "undefined"
	}

	// Set the hostname for the queue
	dbq.hostname = hostname

	// Create and start the specified number of queue channels
	for i := 0; i < dbq.config.ChannelCount; i++ {
		c := &DBUniqueQueueChannel{
			name:       hostname + "/" + strconv.Itoa(i+1),
			consumer:   dbq.consumer,
			isActive:   true,
			processing: false,
			queueDB:    dbq.queueDB,
			consumedDB: dbq.consumedDB,
			lock:       &sync.Mutex{},
			item:       make(chan *UniqueQueueItem),
			config:     dbq.config,
		}
		dbq.channels = append(dbq.channels, c)
		go c.start()
	}

	// Start the connectors for consuming queue items
	go dbq.startConnector()
}

// loadConfig loads the configuration for the DBUniqueQueue from Vault, using default values if not provided.
func (dbq *DBUniqueQueue) loadConfig() error {
	// Construct the path to the queue configuration in Vault
	queuePathConfig := fmt.Sprintf("%s/queue/mgo/%s", dbq.servicePath, dbq.Name)
	// Read the user-specific configuration from Vault
	userConfig := dbq.vaultCfg.ReadPath(queuePathConfig)
	// Initialize the default configuration
	dbqConfig := &UniqueQueueConfiguration{
		QueueName:                     fmt.Sprintf("%s-queue", dbq.Name),
		ConsumedName:                  fmt.Sprintf("%s-queue-consumed", dbq.Name),
		WaitToRetryMS:                 DefaultWaitRetryMilliseconds,
		ChannelCount:                  DefaultChannelCount,
		LogSize:                       DefaultLogSize,
		SelectorDelayEmptyQueueMS:     DefaultSelectorDelayEmptyQueueMilliseconds,
		ConsumedLogExpiredTimeSeconds: int32(DefaultConsumedLogExpiredTimeSeconds),
		OldVersionTimeoutS:            DefaultTimeoutOldVersionToBeClearedSeconds,
		CurVersionTimeoutS:            DefaultTimeoutCurrVersionToBeClearedSeconds,
	}

	// Update configuration values based on userConfig

	// Update ChannelCount if NUM_CONSUMERS is provided
	if userConfig["NUM_CONSUMERS"] != nil {
		if maxNumChannel, err := userConfig["NUM_CONSUMERS"].(json.Number).Int64(); err == nil {
			dbqConfig.ChannelCount = normalizeIntValue(int(maxNumChannel), MinChannelCount, MaxChannelCount)
		}
	}

	// Update LogSize if MAX_LOG_SIZE is provided
	if userConfig["MAX_LOG_SIZE"] != nil {
		if value, err := userConfig["MAX_LOG_SIZE"].(json.Number).Int64(); err == nil {
			dbqConfig.LogSize = normalizeIntValue(int(value), MinLogSize, MaxLogSize)
		}
	}

	// Update WaitToRetryMS if WAIT_TO_RETRY_MILLISECONDS is provided
	if userConfig["WAIT_TO_RETRY_MILLISECONDS"] != nil {
		if value, err := userConfig["WAIT_TO_RETRY_MILLISECONDS"].(json.Number).Int64(); err == nil {
			dbqConfig.WaitToRetryMS = normalizeIntValue(int(value), MinWaitRetryMilliseconds, MaxWaitRetryMilliseconds)
		}
	}

	// Update SelectorDelayEmptyQueueMS if SELECTORS_DELAY_EMPTY_MILLISECONDS is provided
	if userConfig["SELECTORS_DELAY_EMPTY_MILLISECONDS"] != nil {
		if value, err := userConfig["SELECTORS_DELAY_EMPTY_MILLISECONDS"].(json.Number).Int64(); err == nil {
			dbqConfig.SelectorDelayEmptyQueueMS = normalizeIntValue(int(value), MinSelectorDelayEmptyQueueMilliseconds, MaxSelectorDelayEmptyQueueMilliseconds)
		}
	}

	// Update ConsumedLogExpiredTimeSeconds if CONSUMED_LOG_EXPIRED_TIME_SECONDS is provided
	if userConfig["CONSUMED_LOG_EXPIRED_TIME_SECONDS"] != nil {
		if value, err := userConfig["CONSUMED_LOG_EXPIRED_TIME_SECONDS"].(json.Number).Int64(); err == nil {
			dbqConfig.ConsumedLogExpiredTimeSeconds = int32(value)
		}
	}

	// Update OldVersionTimeoutS if TIMEOUT_OLD_VERSION_TO_BE_CLEARED_SECONDS is provided
	if userConfig["TIMEOUT_OLD_VERSION_TO_BE_CLEARED_SECONDS"] != nil {
		if value, err := userConfig["TIMEOUT_OLD_VERSION_TO_BE_CLEARED_SECONDS"].(json.Number).Int64(); err == nil {
			dbqConfig.OldVersionTimeoutS = normalizeIntValue(int(value), MinTimeoutOldVersionToBeClearedSeconds, MaxTimeoutOldVersionToBeClearedSeconds)
		}
	}

	// Update CurVersionTimeoutS if TIMEOUT_CUR_VERSION_TO_BE_CLEARED_SECONDS is provided
	if userConfig["TIMEOUT_CUR_VERSION_TO_BE_CLEARED_SECONDS"] != nil {
		if value, err := userConfig["TIMEOUT_CUR_VERSION_TO_BE_CLEARED_SECONDS"].(json.Number).Int64(); err == nil {
			dbqConfig.CurVersionTimeoutS = normalizeIntValue(int(value), MinTimeoutCurVersionToBeClearedSeconds, MaxTimeoutCurVersionToBeClearedSeconds)
		}
	}

	// Set the updated configuration to the DBUniqueQueue
	dbq.config = dbqConfig
	return nil
}

// startConnector starts the job that queries items from the database and delivers them to the channel.
func (dbq *DBUniqueQueue) startConnector() {
	// Wait for some time for all channels to initialize
	time.Sleep(3 * time.Second)

	// Get the commit hash from the environment variable
	version := os.Getenv("COMMIT_HASH")
	if version == "" {
		// Generate a random version if the commit hash is not available
		version = strconv.Itoa((1000000 + rand.Int()) % 999999)
	}
	dbq.config.Version = version
	// Create a new DBUniqueQueueConnector instance
	dbq.connector = &DBUniqueQueueConnector{
		name:     dbq.hostname + "/connector",
		queueDB:  dbq.queueDB,
		channels: dbq.channels,
		config:   dbq.config,
	}

	// Start the connector in a separate goroutine
	go dbq.connector.start()
}

// Push puts a new item into the queue.
//
// It takes in the data to be added to the queue and the unique key for the item.
// The function returns an error if there is any issue with adding the item.
func (dbq *DBUniqueQueue) Push(data interface{}, uniqueKey string) *e.Error {
	// Call the PushWithKeys function with the provided data, unique key, and nil options.
	return dbq.PushWithKeys(data, uniqueKey, nil)
}

// PushWithKeys adds an item with keys to the queue
func (dbq *DBUniqueQueue) PushWithKeys(data interface{}, uniqueKey string, keys []string) *e.Error {
	// Ensure that the database is initialized before using the queue
	if !dbq.ready {
		panic("Require to init db before using queue.")
	}

	// Create a UniqueQueueItem with the provided data, keys, processBy, and uniqueKey
	var item = UniqueQueueItem{
		Data:      data,
		Keys:      &keys,
		ProcessBy: "NONE",
		UniqueKey: uniqueKey,
	}

	// Save the item to the queue database
	resp := dbq.queueDB.Create(context.Background(), &item)
	if resp.Status == status.DBStatus.Ok {
		return nil // Return nil if the item was successfully added to the queue
	}

	// Return an error if there was an issue adding the item to the queue
	return e.New(resp.Message)
}

// normalizeIntValue takes an integer value and ensures it falls within the provided min and max range.
// If the value is less than the min, it returns min. If the value is greater than the max, it returns max.
func normalizeIntValue(value int, min int, max int) int {
	if value < min {
		return min
	}

	if value > max {
		return max
	}

	return value
}

var (
	IsSigTerm   bool
	stopSignals chan os.Signal
)

// init initializes the stopSignals channel, notifies it for SIGINT and SIGTERM signals, and starts a goroutine to check for signals.
func init() {
	// Create a channel for stop signals
	stopSignals = make(chan os.Signal, 1)

	// Notify the channel for SIGINT and SIGTERM signals
	signal.Notify(stopSignals, syscall.SIGINT, syscall.SIGTERM)

	// Start a goroutine to check for signals
	go checkSig()
}

// checkSig is a function that listens for stop signals and sets a flag if the signal is SIGTERM or SIGINT.
func checkSig() {
	sig := <-stopSignals
	if sig == syscall.SIGTERM || sig == syscall.SIGINT {
		IsSigTerm = true
	}
}
