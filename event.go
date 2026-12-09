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
	"errors"
	"fmt"
	"log"
	"runtime/debug"
	"sync"
	"time"

	"github.com/SENERGY-Platform/platform-connector-lib/iot"
	"github.com/SENERGY-Platform/platform-connector-lib/marshalling"
	"github.com/SENERGY-Platform/platform-connector-lib/model"
	"github.com/SENERGY-Platform/platform-connector-lib/security"
	"github.com/SENERGY-Platform/platform-connector-lib/statistics"
	"github.com/SENERGY-Platform/platform-connector-lib/unitreference"
)

func (this *Connector) unmarshalMsgFromRef(token security.JwtToken, device model.Device, service model.Service, msg map[string]string, iot *iot.Cache) (result map[string]interface{}, err error) {
	result = map[string]interface{}{}
	protocol, err := iot.GetProtocol(service.ProtocolId)
	if err != nil {
		return result, err
	}
	return this.unmarshalMsg(token, device, service, protocol, msg)
}

func (this *Connector) unmarshalMsg(token security.JwtToken, device model.Device, service model.Service, protocol model.Protocol, msg map[string]string) (result map[string]interface{}, err error) {
	result = map[string]interface{}{}
	fallback, fallbackKnown := marshalling.Get(this.Config.SerializationFallback)
	for _, output := range service.Outputs {
		if output.ContentVariable.Name != "" && (fallbackKnown || output.Serialization != "") {
			marshaller, ok := marshalling.Get(string(output.Serialization))
			if !ok {
				return result, errors.New("unknown format " + string(output.Serialization))
			}
			for _, segment := range protocol.ProtocolSegments {
				if segment.Id == output.ProtocolSegmentId {
					segmentMsg, ok := msg[segment.Name]
					if ok {
						out, err := marshaller.Unmarshal(segmentMsg, output.ContentVariable)
						if err != nil && fallbackKnown {
							out, err = fallback.Unmarshal(segmentMsg, output.ContentVariable)
						}
						if err != nil {
							var message interface{} = msg
							if len(msg) == 1 {
								for _, m := range msg {
									message = m
								}
							}
							this.notifyMessageFormatError(device, service, fmt.Errorf("unable to serialize to %v: err=\"%w\"; msg=%#v", string(output.Serialization), err, message))
							return result, err
						}
						result[output.ContentVariable.Name] = out
					}
				}
			}
		}
	}

	err = unitreference.FillUnitsForService(&service, token, this.IotCache)
	if err != nil {
		this.notifyMessageFormatError(device, service, fmt.Errorf("unable to fill units fot serice: %w", err))
		return result, err
	}
	result, err = this.CleanMsg(result, service)
	if err != nil {
		this.notifyMessageFormatError(device, service, fmt.Errorf("unable clean message: %w", err))
		return result, err
	}
	err = this.ValidateMsg(result, service)
	if err != nil {
		this.notifyMessageFormatError(device, service, fmt.Errorf("invalid message: %w", err))
		return result, err
	}
	return result, err
}

type HandledDeviceInfo struct {
	DeviceId     string
	DeviceTypeId string
	ServiceIds   []string
}

func (this *Connector) handleDeviceRefEvent(token security.JwtToken, deviceUri string, serviceUri string, msg EventMsg, qos Qos) (info HandledDeviceInfo, err error) {
	device, err := this.IotCache.WithToken(token).GetDeviceByLocalId(deviceUri)
	if err != nil {
		this.Config.GetLogger().Error("unable to get device by local id", "error", err, "deviceLocalId", deviceUri)
		return info, err
	}
	info.DeviceId = device.Id
	dt, err := this.IotCache.WithToken(token).GetDeviceType(device.DeviceTypeId)
	if err != nil {
		this.Config.GetLogger().Error("unable to get device type", "error", err, "deviceTypeId", device.DeviceTypeId)
		return info, err
	}
	info.DeviceTypeId = dt.Id
	found := false
	for _, service := range dt.Services {
		if service.LocalId == serviceUri && len(service.Outputs) > 0 {
			err = this.handleDeviceEvent(token, device.Id, service.Id, msg, qos)
			if err != nil {
				this.Config.GetLogger().Error("unable to handle device event", "error", err, "deviceId", device.Id, "serviceId", service.Id, "msg", fmt.Sprintf("%#v", msg))
				return info, err
			}
			found = true
			info.ServiceIds = append(info.ServiceIds, service.Id)
		}
	}
	if !found {
		return info, ErrorUnknownLocalServiceId
	}
	return info, nil
}

func (this *Connector) resolveDeviceService(token security.JwtToken, deviceId string, serviceId string) (device model.Device, service model.Service, cache *iot.Cache, err error) {
	cache = this.IotCache.WithToken(token)
	device, err = cache.GetDevice(deviceId)
	if err != nil {
		return
	}
	dt, err := cache.GetDeviceType(device.DeviceTypeId)
	if err != nil {
		return
	}
	for _, s := range dt.Services {
		if s.Id == serviceId {
			service = s
			break
		}
	}
	if len(service.Id) == 0 {
		err = errors.New("unknown service id")
	}
	return
}

func (this *Connector) handleDeviceEvent(token security.JwtToken, deviceId string, serviceId string, msg EventMsg, qos Qos) (err error) {
	device, service, cache, err := this.resolveDeviceService(token, deviceId, serviceId)
	if err != nil {
		return err
	}
	envelope, timestamp, err := this.eventEnvelope(token, deviceId, device, service, cache, msg)
	if err != nil {
		return err
	}
	pl, err := token.GetPayload()
	if err != nil {
		return err
	}

	return this.sendEventEnvelope(envelope, qos, service, pl.UserId, timestamp)
}

// eventEnvelope builds the envelope of an event of the resolved device service and returns the time of its record.
func (this *Connector) eventEnvelope(token security.JwtToken, deviceId string, device model.Device, service model.Service, cache *iot.Cache, msg EventMsg) (envelope model.Envelope, timestamp time.Time, err error) {
	timestamp = time.Now()
	if this.Config.EventTimeProvider != nil {
		msg, timestamp = this.Config.EventTimeProvider(msg)
	}

	eventValue, err := this.unmarshalMsgFromRef(token, device, service, msg, cache)
	if err != nil {
		return envelope, timestamp, err
	}

	envelope = model.Envelope{DeviceId: deviceId, ServiceId: service.Id}
	envelope.Value = eventValue
	return envelope, timestamp, nil
}

// correctionTimestamp returns the record time of a correction: taken from Value, or from Previous if Value is empty (delete).
// Like handleDeviceEvent it keeps the messages the EventTimeProvider returns, so a provider that strips its time
// segment from a copy rather than in place leaves no time segment for the unmarshal.
func (this *Connector) correctionTimestamp(correction CorrectionMsg) (result CorrectionMsg, timestamp time.Time, err error) {
	result = correction
	timestamp = time.Now()
	if len(correction.Value) == 0 && len(correction.Previous) == 0 {
		return result, timestamp, errors.New("correction needs a value or a previous value to determine the point in time")
	}
	if this.Config.EventTimeProvider == nil {
		return result, timestamp, nil
	}
	if len(correction.Previous) > 0 {
		result.Previous, timestamp = this.Config.EventTimeProvider(correction.Previous)
	}
	if len(correction.Value) > 0 {
		result.Value, timestamp = this.Config.EventTimeProvider(correction.Value)
	}
	return result, timestamp, nil
}

func (this *Connector) handleDeviceCorrection(token security.JwtToken, deviceId string, serviceId string, correction CorrectionMsg, qos Qos) (err error) {
	if this.Config.PublishToPostgres {
		return errors.New("corrections are not supported with PublishToPostgres")
	}
	device, service, cache, err := this.resolveDeviceService(token, deviceId, serviceId)
	if err != nil {
		return err
	}
	envelope, timestamp, err := this.correctionEnvelope(token, deviceId, device, service, cache, correction)
	if err != nil {
		return err
	}
	pl, err := token.GetPayload()
	if err != nil {
		return err
	}
	return this.sendEventEnvelope(envelope, qos, service, pl.UserId, timestamp)
}

// correctionEnvelope builds the envelope of a correction of the resolved device service and returns the time of its
// record.
func (this *Connector) correctionEnvelope(token security.JwtToken, deviceId string, device model.Device, service model.Service, cache *iot.Cache, correction CorrectionMsg) (envelope model.Envelope, timestamp time.Time, err error) {
	correction, timestamp, err = this.correctionTimestamp(correction)
	if err != nil {
		return envelope, timestamp, err
	}
	envelope = model.Envelope{DeviceId: deviceId, ServiceId: service.Id}
	if len(correction.Value) > 0 {
		envelope.Value, err = this.unmarshalMsgFromRef(token, device, service, correction.Value, cache)
		if err != nil {
			return envelope, timestamp, err
		}
	}
	envelope.Correction = &model.Correction{Source: correction.Source}
	if len(correction.Previous) > 0 {
		previous, err := this.unmarshalMsgFromRef(token, device, service, correction.Previous, cache)
		if err != nil {
			return envelope, timestamp, err
		}
		// previous mirrors the envelope: its content is the previous value in the form of Envelope.Value.
		// Like in Value, a time field of the value comes from the message itself (the protocol segment content),
		// it is not touched by the EventTimeProvider, which only removes its own key.
		envelope.Correction.Previous = map[string]interface{}{"value": previous}
	}
	return envelope, timestamp, nil
}

func (this *Connector) trySendingResponseAsEvent(cmd model.ProtocolMsg, resp CommandResponseMsg, qos Qos) {
	token, err := this.Security().Access()
	if err != nil {
		this.Config.GetLogger().Error("unable to get access token", "error", err)
		if this.Config.Debug {
			debug.PrintStack()
		}
		return
	}
	eventValue, err := this.unmarshalMsg(token, cmd.Metadata.Device, cmd.Metadata.Service, cmd.Metadata.Protocol, resp)
	if err != nil {
		this.Config.GetLogger().Error("unable to unmarshal response msg", "error", err)
		if this.Config.Debug {
			debug.PrintStack()
		}
		return
	}

	deviceId := TrimIdModifier(cmd.Metadata.Device.Id)
	envelope := model.Envelope{DeviceId: deviceId, ServiceId: cmd.Metadata.Service.Id}
	envelope.Value = eventValue

	pl, err := token.GetPayload()
	if err != nil {
		this.Config.GetLogger().Error("unable to get payload", "error", err)
		if this.Config.Debug {
			debug.PrintStack()
		}
		return
	}

	err = this.sendEventEnvelope(envelope, qos, cmd.Metadata.Service, pl.UserId, time.Now())
	if err != nil {
		this.Config.GetLogger().Error("unable to send event envelope", "error", err)
		if this.Config.Debug {
			debug.PrintStack()
		}
		return
	}
}

func (this *Connector) sendEventEnvelope(envelope model.Envelope, qos Qos, service model.Service, userId string, timestamp time.Time) error {
	jsonMsg, err := json.Marshal(envelope)
	if err != nil {
		this.Config.GetLogger().Error("unable to marshal event envelope", "error", err)
		return err
	}
	if this.Config.Debug {
		now := time.Now()
		defer func(start time.Time) {
			this.Config.GetLogger().Debug("sendEventEnvelope", "duration", time.Now().Sub(start))
		}(now)
	}
	serviceTopic := model.ServiceIdToTopic(envelope.ServiceId)
	producer, err := this.GetProducer(qos)
	if err != nil {
		this.Config.GetLogger().Error("unable to get kafka producer", "error", err)
		return err
	}

	var pgErr error
	var kafkaErr error

	pgWg := sync.WaitGroup{}
	if this.Config.PublishToPostgres {
		if qos == Async {
			this.asyncPgBackpressure <- true //reserve one of the limited go routines
		} else {
			pgWg.Add(1)
		}

		go func() {
			defer func() {
				//a panic in this goroutine would take down the whole connector
				if r := recover(); r != nil {
					this.Config.GetLogger().Error("recovered panic while publishing event to postgres", "panic", r, "deviceId", envelope.DeviceId, "serviceId", envelope.ServiceId)
				}
				if qos == Async {
					<-this.asyncPgBackpressure //free one of the limited go routines
				} else {
					defer pgWg.Done()
				}
			}()
			timescaleStart := time.Now()
			publishErr, shouldNotify := this.postgresPublisher.Publish(envelope, service)
			if publishErr != nil {
				if qos != Async {
					pgErr = publishErr //only the synchronous path waits for this goroutine and can report the error
				}
				this.Config.GetLogger().Error("unable to publish event to postgres", "error", publishErr)
				if shouldNotify {
					this.notifyDeviceOwners(envelope.DeviceId, Notification{
						Title:   "DeviceType Timescale Configuration Error",
						Message: "Error: " + publishErr.Error() + "\n\nDeviceId: " + envelope.DeviceId + "\nService: " + service.Name + " (" + service.LocalId + ")",
					})
				}
				return
			}
			statistics.TimescaleWrite(time.Since(timescaleStart), userId)
			return
		}()
	}
	kafkaStart := time.Now()
	kafkaErr = producer.ProduceWithTimestamp(serviceTopic, string(jsonMsg), envelope.DeviceId, timestamp)
	if kafkaErr != nil {
		if this.Config.FatalKafkaError {
			if this.Config.Debug {
				debug.PrintStack()
			}
			this.Config.GetLogger().Error("FATAL: unable to produce event to kafka", "error", kafkaErr)
			log.Fatal("FATAL: while producing for topic: '", serviceTopic, "' :", kafkaErr)
		}
		this.Config.GetLogger().Error("unable to produce event to service topic", "error", kafkaErr, "topic", serviceTopic)
	}
	statistics.KafkaWrite(time.Since(kafkaStart), userId)

	pgWg.Wait()

	if kafkaErr != nil {
		return fmt.Errorf("%w: %w", ErrKafkaProduce, kafkaErr)
	}
	if pgErr != nil {
		return pgErr
	}
	return nil
}
