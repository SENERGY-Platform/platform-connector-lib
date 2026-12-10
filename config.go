/*
 * Copyright 2018 InfAI (CC SES)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package platform_connector_lib

import (
	"encoding/json"
	"fmt"
	"log"
	"log/slog"
	"os"
	"reflect"
	"regexp"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	struct_logger "github.com/SENERGY-Platform/go-service-base/struct-logger"
	"github.com/segmentio/kafka-go"
)

// Config configures a Connector. Start from DefaultConfig and set the fields it leaves empty, see its documentation.
type Config struct {
	//optional; extracts the event time from an event message, default: time of receipt
	EventTimeProvider func(msg EventMsg) (EventMsg, time.Time)

	KafkaUrl           string
	KafkaResponseTopic string //topic for command responses whose command names no Metadata.ResponseTo
	KafkaGroupName     string
	FatalKafkaError    bool //ends the process on a failed kafka write; otherwise the Handle...Event functions return ErrKafkaProduce
	//name of the protocol; if set (and not "-"), the connector consumes commands from the Kafka topic of this name
	Protocol string

	DeviceRepoUrl    string
	PermissionsV2Url string

	AuthClientId             string //keycloak-client
	AuthClientSecret         string //keycloak-secret
	AuthExpirationTimeBuffer float64
	AuthEndpoint             string
	AuthAssertionKeys        string //PEM of one or more EC P-256 keys (secret); enables the JWT authorization grant for user tokens, empty: legacy token exchange

	JwtPrivateKey string
	JwtExpiration int64
	JwtIssuer     string

	DeviceExpiration      int32
	DeviceTypeExpiration  int32
	TokenCacheExpiration  int32 //only used by the legacy token exchange (without AuthAssertionKeys)
	IotCacheUrl           []string
	TokenCacheUrl         []string //only used by the legacy token exchange (without AuthAssertionKeys)
	Debug                 bool
	SerializationFallback string

	Validate                  bool
	ValidateAllowUnknownField bool
	ValidateAllowMissingField bool
	//accepts a structure with the placeholder "*" as sub content variable, which other platform components do not support
	ValidateAllowStructureWildcard bool

	CharacteristicExpiration int32
	PartitionsNum            int
	ReplicationFactor        int

	PublishToPostgres bool
	PostgresHost      string
	PostgresPort      int
	PostgresUser      string
	PostgresPw        string
	PostgresDb        string

	//if set (and not "-"), the connector starts its own HTTP server on this port and receives commands as POST /commands;
	//alternative: Connector.HttpCommandHandler for the connector's own HTTP server
	HttpCommandConsumerPort string

	AsyncPgThreadMax    int
	AsyncFlushMessages  int
	AsyncFlushFrequency time.Duration
	AsyncCompression    kafka.Compression
	SyncCompression     kafka.Compression

	KafkaConsumerMaxWait  string
	KafkaConsumerMinBytes int
	KafkaConsumerMaxBytes int

	IotCacheTimeout      string
	IotCacheMaxIdleConns int

	NotificationUrl string

	DeviceTypeTopic string //if set (and not "-"), device-type changes on this topic invalidate the cached device types

	KafkaTopicConfigs map[string][]kafka.ConfigEntry

	NotificationsIgnoreDuplicatesWithinS int
	NotificationUserOverwrite            string

	DeveloperNotificationUrl string //optional

	MutedUserNotificationTitles []string

	InitTopics bool

	LogLevel string       `json:"log_level"`
	Logger   *slog.Logger `json:"-"` // optional, will be created if not set
}

// loads config from json in location and used environment variables (e.g KafkaUrl --> ZOOKEEPER_URL)
func LoadConfig(location string) (config Config, err error) {
	file, error := os.Open(location)
	if error != nil {
		log.Println("error on config load: ", error)
		return config, error
	}
	decoder := json.NewDecoder(file)
	error = decoder.Decode(&config)
	if error != nil {
		log.Println("invalid config json: ", error)
		return config, error
	}
	handleEnvironmentVars(&config)
	return config, nil
}

var camel = regexp.MustCompile("(^[^A-Z]*|[A-Z]*)([A-Z][^A-Z]+|$)")

func fieldNameToEnvName(s string) string {
	var a []string
	for _, sub := range camel.FindAllStringSubmatch(s, -1) {
		if sub[1] != "" {
			a = append(a, sub[1])
		}
		if sub[2] != "" {
			a = append(a, sub[2])
		}
	}
	return strings.ToUpper(strings.Join(a, "_"))
}

// preparations for docker
func handleEnvironmentVars(config *Config) {
	configValue := reflect.Indirect(reflect.ValueOf(config))
	configType := configValue.Type()
	for index := 0; index < configType.NumField(); index++ {
		fieldName := configType.Field(index).Name
		envName := fieldNameToEnvName(fieldName)
		envValue := os.Getenv(envName)
		if envValue != "" {
			fmt.Println("use environment variable: ", envName, " = ", envValue)
			if configValue.FieldByName(fieldName).Kind() == reflect.Int64 {
				i, _ := strconv.ParseInt(envValue, 10, 64)
				configValue.FieldByName(fieldName).SetInt(i)
			}
			if configValue.FieldByName(fieldName).Kind() == reflect.String {
				configValue.FieldByName(fieldName).SetString(envValue)
			}
			if configValue.FieldByName(fieldName).Kind() == reflect.Bool {
				b, _ := strconv.ParseBool(envValue)
				configValue.FieldByName(fieldName).SetBool(b)
			}
			if configValue.FieldByName(fieldName).Kind() == reflect.Float64 {
				f, _ := strconv.ParseFloat(envValue, 64)
				configValue.FieldByName(fieldName).SetFloat(f)
			}
			if configValue.FieldByName(fieldName).Kind() == reflect.Slice {
				val := []string{}
				for _, element := range strings.Split(envValue, ",") {
					val = append(val, strings.TrimSpace(element))
				}
				configValue.FieldByName(fieldName).Set(reflect.ValueOf(val))
			}
			if configValue.FieldByName(fieldName).Kind() == reflect.Map {
				value := map[string]string{}
				for _, element := range strings.Split(envValue, ",") {
					keyVal := strings.Split(element, ":")
					key := strings.TrimSpace(keyVal[0])
					val := strings.TrimSpace(keyVal[1])
					value[key] = val
				}
				configValue.FieldByName(fieldName).Set(reflect.ValueOf(value))
			}
		}
	}
}

func (this *Config) GetLogger() *slog.Logger {
	if this.Logger == nil {
		if this.Debug {
			this.LogLevel = "debug"
		}
		if this.LogLevel == "" {
			this.LogLevel = "info"
		}
		info, ok := debug.ReadBuildInfo()
		project := ""
		org := ""
		if ok {
			if parts := strings.Split(info.Main.Path, "/"); len(parts) > 2 {
				project = strings.Join(parts[2:], "/")
				org = strings.Join(parts[:2], "/")
			}
		}
		this.Logger = struct_logger.New(
			struct_logger.Config{
				Handler:    struct_logger.JsonHandlerSelector,
				Level:      this.LogLevel,
				TimeFormat: time.RFC3339Nano,
				TimeUtc:    true,
				AddMeta:    true,
			},
			os.Stdout,
			org,
			project,
		)
		slog.SetDefault(this.Logger)
		slog.SetLogLoggerLevel(slog.LevelInfo)
	}
	return this.Logger
}

// DefaultConfig returns a Config with the values that are the same for every connector: cache expirations,
// Kafka batching and compression, validation, topic names and notification handling. Override what differs.
//
// Left empty, to be set by the connector:
//   - KafkaUrl, KafkaGroupName
//   - DeviceRepoUrl, PermissionsV2Url
//   - AuthEndpoint, AuthClientId, AuthClientSecret, and AuthAssertionKeys for the JWT authorization grant
//   - IotCacheUrl (memcached); empty uses an in-process cache only
//   - TokenCacheUrl (memcached), only for the legacy token exchange without AuthAssertionKeys; empty caches no tokens
//   - NotificationUrl; empty logs a warning instead of sending a notification
//   - the command way: Protocol, HttpCommandConsumerPort or Connector.HttpCommandHandler, see Connector.Start
//
// Optional: DeveloperNotificationUrl, PublishToPostgres with the Postgres fields, EventTimeProvider, Logger.
func DefaultConfig() Config {
	return Config{
		KafkaResponseTopic: "response",
		FatalKafkaError:    false,

		AuthExpirationTimeBuffer: 10,

		DeviceExpiration:         60,
		DeviceTypeExpiration:     60,
		CharacteristicExpiration: 60,
		TokenCacheExpiration:     3600,

		Validate:                  true,
		ValidateAllowUnknownField: true,
		ValidateAllowMissingField: true,

		PartitionsNum:     1,
		ReplicationFactor: 1,

		AsyncPgThreadMax:    1000,
		AsyncFlushMessages:  200,
		AsyncFlushFrequency: 500 * time.Millisecond,
		AsyncCompression:    kafka.Snappy,
		SyncCompression:     kafka.Snappy,

		KafkaConsumerMaxWait:  "1s",
		KafkaConsumerMinBytes: 1000,
		KafkaConsumerMaxBytes: 1000000,

		IotCacheTimeout:      "200ms",
		IotCacheMaxIdleConns: 100,

		DeviceTypeTopic: "device-types",

		NotificationsIgnoreDuplicatesWithinS: 3600,
		MutedUserNotificationTitles:          []string{"Device-Message Format-Error", "Client-Error"},

		LogLevel: "info",
	}
}
