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
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strconv"
	"sync"
	"time"

	developerNotifications "github.com/SENERGY-Platform/developer-notifications/pkg/client"
	"github.com/SENERGY-Platform/platform-connector-lib/httpcommand"
	"github.com/SENERGY-Platform/platform-connector-lib/iot"
	"github.com/SENERGY-Platform/platform-connector-lib/kafka"
	"github.com/SENERGY-Platform/platform-connector-lib/model"
	"github.com/SENERGY-Platform/platform-connector-lib/msgvalidation"
	"github.com/SENERGY-Platform/platform-connector-lib/psql"
	"github.com/SENERGY-Platform/platform-connector-lib/security"
	kafka2 "github.com/segmentio/kafka-go"
)

type ProtocolSegmentName = string
type CommandResponseMsg = map[ProtocolSegmentName]string
type CommandRequestMsg = map[ProtocolSegmentName]string
type EventMsg = map[ProtocolSegmentName]string

// DeviceCommandHandler handles a command synchronously: it sends requestMsg to the device and returns the device's
// answer, which the connector then sends back to the platform as command response with the given qos.
// deviceUri and serviceUri are the local ids of device and service. Use it when the device answers within the call.
//
// ctx is the context of the HTTP request for commands received over HTTP (Config.HttpCommandConsumerPort or
// Connector.HttpCommandHandler) and the consumer context for commands from Kafka (Config.Protocol).
// The handler is called concurrently.
type DeviceCommandHandler func(ctx context.Context, deviceId string, deviceUri string, serviceId string, serviceUri string, requestMsg CommandRequestMsg) (responseMsg CommandResponseMsg, qos Qos, err error)

// AsyncCommandHandler hands a command to the device without waiting for its answer. Once the answer arrives, the
// connector sends it with Connector.HandleCommandResponse, passing commandRequest unchanged so the response finds
// its way back. t is the time the command was received. Use it when the device answers later or on another channel,
// for example over MQTT.
//
// ctx is the same as for DeviceCommandHandler. For a command received over HTTP it ends when the handler returns;
// work that outlives the call needs its own context, for example context.WithoutCancel(ctx).
// The handler is called concurrently.
type AsyncCommandHandler func(ctx context.Context, commandRequest model.ProtocolMsg, requestMsg CommandRequestMsg, t time.Time) (err error)

var ErrorUnknownLocalServiceId = errors.New("unknown local service id")

// ErrKafkaProduce wraps the kafka write error that the Handle...Event functions
// return, so a caller can tell a platform-side failure from a bad message.
// Unless Config.FatalKafkaError is set, the event is not delivered and the
// caller decides what happens next, for example rejecting it towards the device.
var ErrKafkaProduce = errors.New("unable to produce event to kafka")

type Qos int

const (
	Async Qos = iota
	Sync
	SyncIdempotent
)

type Security interface {
	Access() (token security.JwtToken, err error)
	ResetAccess()
	GenerateUserTokenById(userid string) (token security.JwtToken, err error)
	GenerateUserToken(username string) (token security.JwtToken, err error)
	ExchangeUserToken(userid string, remoteInfo model.RemoteInfo) (token security.JwtToken, err error)
	GetUserToken(username string, password string, remoteInfo model.RemoteInfo) (token security.JwtToken, err error)
	GetCachedUserToken(username string, remoteInfo model.RemoteInfo) (token security.JwtToken, err error)
	GetUserId(username string) (userid string, err error)
	GetUserRoles(userid string) (roles []string, err error)
}

// Connector connects a protocol to the platform. Create it with New, set exactly one command handler
// (SetDeviceCommandHandler or SetAsyncCommandHandler) and call Start. Afterwards devices send events with the
// Handle...Event functions; Security and IotCache give access to tokens and to devices and device types.
type Connector struct {
	Config Config
	//asyncCommandHandler and deviceCommandHandler are mutually exclusive
	deviceCommandHandler   DeviceCommandHandler //must be able to handle concurrent calls
	asyncCommandHandler    AsyncCommandHandler  //must be able to handle concurrent calls
	httpCommandHandlerUsed bool                 //set by HttpCommandHandler, counts as command consumer in StartConsumer
	producer               map[Qos]kafka.ProducerInterface
	postgresPublisher      *psql.Publisher
	iot                    *iot.Iot
	security               Security

	// IotCache reads devices, device types and protocols through the cache configured with IotCacheUrl.
	// Use IotCache.WithToken(token) with a user token from Security.
	IotCache *iot.PreparedCache

	asyncPgBackpressure chan bool //used to limit go routines for async postgres publishing

	devNotifications developerNotifications.Client
}

// New creates a connector without starting anything. Start it with Start once a command handler is set.
// DefaultConfig returns a config with the values that are the same for every connector.
func New(config Config) (connector *Connector, err error) {
	config = setConfigDefaults(config)
	var publisher *psql.Publisher
	if config.PublishToPostgres {
		publisher, err = psql.New(config.PostgresHost, config.PostgresPort, config.PostgresUser, config.PostgresPw, config.PostgresDb, config.GetLogger(), &sync.WaitGroup{}, context.Background())
		if err != nil {
			return nil, err
		}
	}

	asyncPgThreadMax := config.AsyncPgThreadMax
	if asyncPgThreadMax == 0 {
		asyncPgThreadMax = 1000
	}

	sec, err := security.New(
		config.AuthEndpoint,
		config.AuthClientId,
		config.AuthClientSecret,
		config.JwtIssuer,
		config.JwtPrivateKey,
		config.JwtExpiration,
		config.AuthExpirationTimeBuffer,
		config.TokenCacheExpiration,
		config.TokenCacheUrl,
		5,
		500*time.Millisecond,
		config.GetLogger(),
		security.WithJWTGrant(config.AuthAssertionKeys),
	)
	if err != nil {
		return nil, err
	}

	connector = &Connector{
		Config:              config,
		iot:                 iot.New(config.DeviceRepoUrl, config.PermissionsV2Url, config.GetLogger()),
		security:            sec,
		postgresPublisher:   publisher,
		asyncPgBackpressure: make(chan bool, asyncPgThreadMax),
	}
	iotCacheTimeout := 200 * time.Millisecond
	if timeout, err := time.ParseDuration(config.IotCacheTimeout); err != nil {
		config.GetLogger().Warn("invalid IotCacheTimeout; use default 200ms", "error", err)
	} else {
		iotCacheTimeout = timeout
	}
	connector.IotCache, err = iot.NewCache(connector.iot, config.DeviceExpiration, config.DeviceTypeExpiration, config.CharacteristicExpiration, config.IotCacheMaxIdleConns, iotCacheTimeout, config.IotCacheUrl...)
	if err != nil {
		return nil, err
	}

	if config.DeveloperNotificationUrl != "" && config.DeveloperNotificationUrl != "-" {
		connector.devNotifications = developerNotifications.New(config.DeveloperNotificationUrl)
	}
	return connector, nil
}

func setConfigDefaults(config Config) Config {
	if config.KafkaTopicConfigs == nil {
		config.KafkaTopicConfigs = map[string][]kafka2.ConfigEntry{
			config.DeviceTypeTopic: {
				{
					ConfigName:  "retention.ms",
					ConfigValue: "-1",
				},
				{
					ConfigName:  "retention.bytes",
					ConfigValue: "-1",
				},
				{
					ConfigName:  "cleanup.policy",
					ConfigValue: "compact",
				},
				{
					ConfigName:  "delete.retention.ms",
					ConfigValue: "86400000",
				},
				{
					ConfigName:  "segment.ms",
					ConfigValue: "604800000",
				},
				{
					ConfigName:  "min.cleanable.dirty.ratio",
					ConfigValue: "0.1",
				},
			},
			config.KafkaResponseTopic: {
				{
					ConfigName:  "retention.ms",
					ConfigValue: "86400000", //1000 * 60 * 60 * 24
				},
			},
			config.Protocol: {
				{
					ConfigName:  "retention.ms",
					ConfigValue: "86400000", //1000 * 60 * 60 * 24
				},
			},
			"urn_infai_ses_service_": {
				{
					ConfigName:  "retention.ms",
					ConfigValue: "31536000000", //365 * 1000 * 60 * 60 * 24
				},
			},
		}
	}
	return config
}

// SetDeviceCommandHandler sets the handler for commands whose answer the device returns within the call.
// It panics if an AsyncCommandHandler is already set; a connector has exactly one command handler.
func (this *Connector) SetDeviceCommandHandler(handler DeviceCommandHandler) *Connector {
	if this.asyncCommandHandler != nil {
		panic("try setting command handler while async command handler exists")
	}
	this.deviceCommandHandler = handler
	return this
}

// SetAsyncCommandHandler sets the handler for commands whose answer arrives later and is sent with
// HandleCommandResponse. It panics if a DeviceCommandHandler is already set; a connector has exactly one command handler.
func (this *Connector) SetAsyncCommandHandler(handler AsyncCommandHandler) *Connector {
	if this.deviceCommandHandler != nil {
		panic("try setting async command handler while device command handler exists")
	}
	this.asyncCommandHandler = handler
	return this
}

// HttpCommandHandler returns a handler that receives commands as POST requests and passes them to the command
// handler, with the request context. Mount it in the connector's own HTTP server, under the route the platform sends
// commands to (by convention POST /commands); it does not check the path itself.
// Call it before Start: it then counts as command consumer, so neither Config.Protocol nor
// Config.HttpCommandConsumerPort has to be set.
func (this *Connector) HttpCommandHandler() http.Handler {
	this.httpCommandHandlerUsed = true
	return httpcommand.NewHandler(this.Config.GetLogger(), func(ctx context.Context, msg []byte) error {
		return this.handleCommand(ctx, msg, time.Now())
	})
}

// Start creates the Kafka producers for the given qos levels (all three if none is given) and starts the command
// consumers. It is the usual way to start a connector; InitProducer and StartConsumer are its two halves, for
// connectors that need to do something in between.
//
// Commands reach the connector on up to three ways, of which at least one must be configured:
//   - Config.Protocol: a Kafka consumer on the topic of that name
//   - Config.HttpCommandConsumerPort: an HTTP server of its own on that port, with POST /commands
//   - HttpCommandHandler: a handler for the connector's own HTTP server
//
// Additionally, if Config.DeviceTypeTopic is set, a Kafka consumer invalidates the cached device types on change.
func (this *Connector) Start(ctx context.Context, qosList ...Qos) (err error) {
	list := append([]Qos{}, qosList...)
	if len(list) == 0 {
		list = []Qos{Async, Sync, SyncIdempotent}
	}
	err = this.InitProducer(ctx, list)
	if err != nil {
		return err
	}
	return this.StartConsumer(ctx)
}

// StartConsumer starts the command consumers and the device-type cache invalidation, see Start.
func (this *Connector) StartConsumer(ctx context.Context) (err error) {
	if this.deviceCommandHandler == nil && this.asyncCommandHandler == nil {
		return errors.New("missing command handler; use SetAsyncCommandHandler() or SetDeviceCommandHandler()")
	}

	used := false
	maxWait := 100 * time.Millisecond

	if this.Config.Protocol != "" && this.Config.Protocol != "-" {
		if this.Config.KafkaConsumerMaxWait != "" && this.Config.KafkaConsumerMaxWait != "-" {
			maxWait, err = time.ParseDuration(this.Config.KafkaConsumerMaxWait)
			if err != nil {
				return errors.New("unable to parse KafkaConsumerMaxWait as duration: " + err.Error())
			}
		}

		used = true
		err = kafka.NewConsumer(ctx, kafka.ConsumerConfig{
			KafkaUrl:       this.Config.KafkaUrl,
			GroupId:        this.Config.KafkaGroupName,
			Topic:          this.Config.Protocol,
			MinBytes:       this.Config.KafkaConsumerMinBytes,
			MaxBytes:       this.Config.KafkaConsumerMaxBytes,
			MaxWait:        maxWait,
			TopicConfigMap: this.Config.KafkaTopicConfigs,
			InitTopic:      this.Config.InitTopics,
			Logger:         this.Config.GetLogger(),
		}, func(topic string, msg []byte, t time.Time) error {
			if string(msg) == "topic_init" {
				return nil
			}
			return this.handleCommand(ctx, msg, t)
		}, func(err error) {
			this.Config.GetLogger().Error("FATAL ERROR: kafka consumer", "error", err)
			log.Fatal(err)
		})
		if err != nil {
			return err
		}
	}

	if this.Config.HttpCommandConsumerPort != "" && this.Config.HttpCommandConsumerPort != "-" {
		used = true
		err = httpcommand.StartConsumerWithContext(ctx, this.Config.GetLogger(), this.Config.HttpCommandConsumerPort, func(ctx context.Context, msg []byte) error {
			return this.handleCommand(ctx, msg, time.Now())
		})
		if err != nil {
			return err
		}
	}

	if !used && !this.httpCommandHandlerUsed {
		return errors.New("no command consumer set; set at least one of the config fields Protocol, HttpCommandConsumerPort or call HttpCommandHandler() before Start()")
	}

	//iot cache invalidation
	if this.Config.DeviceTypeTopic != "" && this.Config.DeviceTypeTopic != "-" {
		err = kafka.NewConsumer(ctx, kafka.ConsumerConfig{
			KafkaUrl:       this.Config.KafkaUrl,
			GroupId:        this.Config.KafkaGroupName,
			Topic:          this.Config.DeviceTypeTopic,
			MinBytes:       this.Config.KafkaConsumerMinBytes,
			MaxBytes:       this.Config.KafkaConsumerMaxBytes,
			MaxWait:        maxWait,
			TopicConfigMap: this.Config.KafkaTopicConfigs,
			InitTopic:      this.Config.InitTopics,
			Logger:         this.Config.GetLogger(),
		}, func(topic string, msg []byte, t time.Time) error {
			if string(msg) == "topic_init" {
				return nil
			}
			command := DeviceTypeCommand{}
			err = json.Unmarshal(msg, &command)
			if err != nil {
				this.Config.GetLogger().Error("unable to unmarshal consumed  device-type command message", "error", err, "topic", this.Config.DeviceTypeTopic)
				return nil
			}
			this.Config.GetLogger().Info("invalidate cache for device-type", "id", command.Id)
			this.IotCache.InvalidateDeviceTypeCache(command.Id)
			return nil
		}, func(err error) {
			this.Config.GetLogger().Error("kafka consumer error", "error", err, "topic", this.Config.DeviceTypeTopic)
		})
	}

	return nil
}

type DeviceTypeCommand struct {
	Command string `json:"command"`
	Id      string `json:"id"`
}

// InitProducer creates the Kafka producers for the given qos levels, see Start.
func (this *Connector) InitProducer(ctx context.Context, qosList []Qos) (err error) {
	this.producer = map[Qos]kafka.ProducerInterface{}
	for _, qos := range qosList {
		err = this.initProducer(ctx, qos)
		if err != nil {
			return err
		}
	}
	return nil
}

func (this *Connector) initProducer(ctx context.Context, qos Qos) (err error) {
	partitionsNum := 1
	replFactor := 1
	sync := false
	idempotent := false
	if this.Config.PartitionsNum != 0 {
		partitionsNum = this.Config.PartitionsNum
	}
	if this.Config.ReplicationFactor != 0 {
		replFactor = this.Config.ReplicationFactor
	}
	switch qos {
	case Sync:
		sync = true
		idempotent = false
	case Async:
		sync = false
		idempotent = false
	case SyncIdempotent:
		sync = true
		idempotent = true
	default:
		return errors.New("unknown qos=" + strconv.Itoa(int(qos)))
	}
	this.producer[qos], err = kafka.PrepareProducerWithConfig(ctx, this.Config.KafkaUrl, kafka.Config{
		AsyncFlushMessages:  this.Config.AsyncFlushMessages,
		AsyncFlushFrequency: this.Config.AsyncFlushFrequency,
		AsyncCompression:    this.Config.AsyncCompression,
		SyncCompression:     this.Config.SyncCompression,
		Sync:                sync,
		SyncIdempotent:      idempotent,
		PartitionNum:        partitionsNum,
		ReplicationFactor:   replFactor,
		TopicConfigMap:      this.Config.KafkaTopicConfigs,
		InitTopics:          this.Config.InitTopics,
		Logger:              this.Config.GetLogger(),
	})
	if err != nil {
		this.Config.GetLogger().Error("unable to prepare producer", "error", err)
		return err
	}
	return
}

func (this *Connector) HandleDeviceEvent(username string, password string, deviceId string, serviceId string, protocolParts map[string]string, qos Qos, remoteInfo model.RemoteInfo) (err error) {
	token, err := this.security.GetUserToken(username, password, remoteInfo)
	if err != nil {
		if !errors.Is(err, security.ErrBadLogin) {
			this.Config.GetLogger().Error("unable to get user token", "error", err, "username", username)
		} else {
			this.Config.GetLogger().Info("unable to get user token", "error", err, "username", username)
		}
		return err
	}
	return this.HandleDeviceEventWithAuthToken(token, deviceId, serviceId, protocolParts, qos)
}

func (this *Connector) HandleDeviceEventWithAuthToken(token security.JwtToken, deviceId string, serviceId string, eventMsg EventMsg, qos Qos) (err error) {
	return this.handleDeviceEvent(token, deviceId, serviceId, eventMsg, qos)
}

// CorrectionMsg describes the correction of one point. Value is the new value; nil deletes the point.
// Previous is the replaced value (optional, for traceability); it is sent as {"value": <previous>} in the form of the
// envelope's value, including its time field. Source names the origin of the correction (optional).
// The point is addressed by the time of Value (or of Previous if Value is nil), determined like for any event.
type CorrectionMsg struct {
	Value    EventMsg
	Previous EventMsg
	Source   string
}

// HandleDeviceCorrectionWithAuthToken sends a correction of a device event. The same device, device type and service
// checks as for HandleDeviceEventWithAuthToken apply.
func (this *Connector) HandleDeviceCorrectionWithAuthToken(token security.JwtToken, deviceId string, serviceId string, correction CorrectionMsg, qos Qos) (err error) {
	return this.handleDeviceCorrection(token, deviceId, serviceId, correction, qos)
}

func (this *Connector) HandleDeviceRefEvent(username string, password string, deviceUri string, serviceUri string, eventMsg EventMsg, qos Qos, remoteInfo model.RemoteInfo) (info HandledDeviceInfo, err error) {
	token, err := this.security.GetUserToken(username, password, remoteInfo)
	if err != nil {
		if !errors.Is(err, security.ErrBadLogin) {
			this.Config.GetLogger().Error("unable to get user token", "error", err, "username", username)
		} else {
			this.Config.GetLogger().Info("unable to get user token", "error", err, "username", username)
		}
		return info, err
	}
	return this.HandleDeviceRefEventWithAuthToken(token, deviceUri, serviceUri, eventMsg, qos)
}

func (this *Connector) HandleDeviceRefEventWithAuthToken(token security.JwtToken, deviceUri string, serviceUri string, eventMsg EventMsg, qos Qos) (info HandledDeviceInfo, err error) {
	return this.handleDeviceRefEvent(token, deviceUri, serviceUri, eventMsg, qos)
}

func (this *Connector) HandleDeviceIdentEvent(username string, password string, deviceId string, localDeviceId string, serviceId string, localServiceId string, eventMsg EventMsg, qos Qos, remoteInfo model.RemoteInfo) (info HandledDeviceInfo, err error) {
	token, err := this.security.GetUserToken(username, password, remoteInfo)
	if err != nil {
		if !errors.Is(err, security.ErrBadLogin) {
			this.Config.GetLogger().Error("unable to get user token", "error", err, "username", username)
		} else {
			this.Config.GetLogger().Info("unable to get user token", "error", err, "username", username)
		}
		return info, err
	}
	return this.HandleDeviceIdentEventWithAuthToken(token, deviceId, localDeviceId, serviceId, localServiceId, eventMsg, qos)
}

func (this *Connector) HandleDeviceIdentEventWithAuthToken(token security.JwtToken, deviceId string, localDeviceId string, serviceId string, localServiceId string, eventMsg EventMsg, qos Qos) (info HandledDeviceInfo, err error) {
	var device model.Device
	if deviceId == "" {
		if localDeviceId == "" {
			return info, errors.New("missing deviceId or localDeviceId")
		} else {
			device, err = this.IotCache.WithToken(token).GetDeviceByLocalId(localDeviceId)
			if err != nil {
				this.Config.GetLogger().Error("unable to get device by localId", "error", err, "localDeviceId", localDeviceId)
				return info, err
			}
			deviceId = device.Id
		}
	} else {
		device, err = this.IotCache.WithToken(token).GetDevice(deviceId)
		if err != nil {
			this.Config.GetLogger().Error("unable to get device", "error", err, "deviceId", deviceId)
			return info, err
		}
	}
	info.DeviceId = device.Id
	dt, err := this.IotCache.WithToken(token).GetDeviceType(device.DeviceTypeId)
	if err != nil {
		this.Config.GetLogger().Error("unable to get device type", "error", err, "deviceTypeId", device.DeviceTypeId)
		return info, err
	}
	info.DeviceTypeId = dt.Id
	if serviceId == "" {
		if localServiceId == "" {
			return info, errors.New("missing serviceId or localServiceId")
		} else {
			for _, service := range dt.Services {
				if service.LocalId == localServiceId && len(service.Outputs) > 0 {
					serviceId = service.Id
				}
			}
			if serviceId == "" {
				return info, ErrorUnknownLocalServiceId
			}
		}
	}
	info.ServiceIds = []string{serviceId}
	err = this.handleDeviceEvent(token, deviceId, serviceId, eventMsg, qos)
	if err != nil {
		this.Config.GetLogger().Error("unable to handle device event", "error", err, "deviceId", deviceId, "serviceId", serviceId)
		return info, err
	}
	return info, nil
}

// Security returns the token handling: the connector's own token (Access) and user tokens, for example to check a
// device's login (GetUserToken) or to act on behalf of a device owner (GenerateUserTokenById).
func (this *Connector) Security() Security {
	return this.security
}

// Iot returns the uncached client for device-repository and permissions; prefer IotCache for reads.
func (this *Connector) Iot() *iot.Iot {
	return this.iot
}

func (this *Connector) ValidateMsg(msg map[string]interface{}, service model.Service) error {
	if !this.Config.Validate {
		return nil
	}
	return msgvalidation.ValidateWithOptions(msg, service, msgvalidation.Options{
		AllowAdditionalFields:  this.Config.ValidateAllowUnknownField,
		AllowMissingFields:     this.Config.ValidateAllowMissingField,
		AllowStructureWildcard: this.Config.ValidateAllowStructureWildcard,
	})
}

func (this *Connector) CleanMsg(msg map[string]interface{}, service model.Service) (map[string]interface{}, error) {
	return msgvalidation.Clean(msg, service)
}

func (this *Connector) GetProducer(qos Qos) (producer kafka.ProducerInterface, err error) {
	producer, ok := this.producer[qos]
	if !ok {
		return producer, errors.New("no matching producer for qos=" + strconv.Itoa(int(qos)) + " found")
	}
	return producer, nil
}
