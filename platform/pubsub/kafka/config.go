package kafka

import (
	"crypto/tls"
	"crypto/x509"
	"strings"

	//"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/log"
	//"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	//"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/config/vault"
	//"github.com/IBM/sarama"
	"github.com/Shopify/sarama"
	//"fmt"
	"time"

	"github.com/google/uuid"
)

/*
	c, err := kafka.NewConsumer(&kafka.ConfigMap{
			"bootstrap.servers":        bootstrapServers,
			"group.id":                 group,
			"heartbeat.interval.ms":    100,
			"session.timeout.ms":       45000,
			"max.poll.interval.ms":     60000,
			"enable.auto.commit":       false,
			"auto.offset.reset":        "earliest",
			"enable.auto.offset.store": false,

			"security.protocol":                   "sasl_ssl",
			"sasl.mechanism":                      "PLAIN",
			"sasl.username":                       "xxxx",
			"sasl.password":                       "xxxx",
			"debug":                               "all",
		})
*/
func NewProducerConfig(storeCfg map[string]string) *sarama.Config {
	/*return &kafka.ConfigMap{
			"bootstrap.servers": "localhost",
			"security.protocol": "SASL_PLAINTEXT",
			"sasl.mechanism":    "PLAIN",
			"sasl.username":     storeCfg["USERNAME"],
			"sasl.password":     storeCfg["PASSWORD"],
			"default.topic.config": kafka.ConfigMap{"acks": RequiredAcks, "partitioner": Partitioner, "request.timeout.ms": Configuration().RequestTimeOut,
			"message.timeout.ms": Configuration().MessageTimeOut},
			"message.send.max.retries": Configuration().MessageMaxRetries,
			"retry.backoff.ms":         Configuration().MessageRetryBackOff,
			"go.produce.channel.size":  1,
	        "queue.buffering.max.messages": 1,
		}
	*/
	conf := sarama.NewConfig()
	conf.Producer.Retry.Max = 3
	conf.Producer.RequiredAcks = sarama.WaitForAll
	conf.Producer.Return.Successes = true
	conf.Producer.Idempotent = true
	conf.Net.MaxOpenRequests = 1
	conf.Metadata.Full = true
	conf.Version = sarama.V2_1_0_0
	conf.ClientID = "Platform-1.0.1-Producer"
	conf.Metadata.Full = true
	if storeCfg["USERNAME"] != "" && storeCfg["PASSWORD"] != "" {
		conf.Net.SASL.Enable = true
		conf.Net.SASL.User = storeCfg["USERNAME"]
		conf.Net.SASL.Password = storeCfg["PASSWORD"]
		conf.Net.SASL.Handshake = true
		/*if strings.ToLower(storeCfg["SHA_ALGORITHM"]) == "sha512" {
			conf.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient { return &XDGSCRAMClient{HashGeneratorFcn: SHA512} }
			conf.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA512
		} else {
			conf.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient { return &XDGSCRAMClient{HashGeneratorFcn: SHA256} }
			conf.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA256

		}*/
	}
	if strings.ToLower(storeCfg["USE_SSL"]) == "yes" || strings.ToLower(storeCfg["USE_SSL"]) == "true" {
		conf.Net.TLS.Enable = true
		conf.Net.TLS.Config = createTLSConfiguration(storeCfg)
	}
	return conf
}

func NewConsumerConfig(storeCfg map[string]string) *sarama.Config {
	conf := sarama.NewConfig()
	conf.Metadata.Full = true
	//conf.Version = sarama.V0_10_0_0
	conf.ClientID = "Platform-1.0.1-Consumer" + "-" + uuid.New().String()
	conf.Metadata.Full = true
	conf.Consumer.Group.Session.Timeout = 30 * time.Second
	conf.Consumer.MaxProcessingTime = 60 * 60 * time.Second
	conf.Consumer.Group.Rebalance.Timeout = 60 * time.Second
	conf.Consumer.Group.Heartbeat.Interval = 3 * time.Second
	if storeCfg["USERNAME"] != "" && storeCfg["PASSWORD"] != "" {
		conf.Net.SASL.Enable = true
		conf.Net.SASL.User = storeCfg["USERNAME"]
		conf.Net.SASL.Password = storeCfg["PASSWORD"]
		conf.Net.SASL.Handshake = true
		/*if strings.ToLower(storeCfg["SHA_ALGORITHM"]) == "sha512" {
			conf.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient { return &XDGSCRAMClient{HashGeneratorFcn: SHA512} }
			conf.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA512
		} else {
			conf.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient { return &XDGSCRAMClient{HashGeneratorFcn: SHA256} }
			conf.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA256

		}*/
	}
	if strings.ToLower(storeCfg["USE_SSL"]) == "yes" || strings.ToLower(storeCfg["USE_SSL"]) == "true" {
		conf.Net.TLS.Enable = true
		conf.Net.TLS.Config = createTLSConfiguration(storeCfg)
	}
	return conf
}
func createTLSConfiguration(storeCfg map[string]string) (t *tls.Config) {
	verify_ssl := false
	if strings.ToLower(storeCfg["VERIFY_SSL"]) == "true" || strings.ToLower(storeCfg["VERIFY_SSL"]) == "yes" {
		verify_ssl = true
	}
	t = &tls.Config{
		InsecureSkipVerify: verify_ssl,
	}
	if storeCfg["SSL_CERT"] != "" && storeCfg["SSL_KEY"] != "" && storeCfg["SSL_CA"] != "" {
		cert, err := tls.X509KeyPair([]byte(storeCfg["SSL_CERT"]), []byte(storeCfg["SSL_KEY"]))
		if err != nil {
			log.Error(err.Error(), "KAFKA_SSL_CONFIG")
		}
		caCertPool := x509.NewCertPool()
		caCertPool.AppendCertsFromPEM([]byte(storeCfg["SSL_CA"]))
		verify_ssl := false
		if storeCfg["VERIFY_SSL"] != "" {
			if strings.ToLower(storeCfg["VERIFY_SSL"]) == "yes" || strings.ToLower(storeCfg["VERIFY_SSL"]) == "true" {
				verify_ssl = true
			}
		}
		t = &tls.Config{
			Certificates:       []tls.Certificate{cert},
			RootCAs:            caCertPool,
			InsecureSkipVerify: verify_ssl,
		}
	}
	return t
}
