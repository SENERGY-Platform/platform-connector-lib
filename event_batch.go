/*
 * Copyright 2026 InfAI (CC SES)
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
	"time"

	"github.com/SENERGY-Platform/platform-connector-lib/kafka"
	"github.com/SENERGY-Platform/platform-connector-lib/model"
	"github.com/SENERGY-Platform/platform-connector-lib/security"
	"github.com/SENERGY-Platform/platform-connector-lib/statistics"
)

// HandleDeviceEventsWithAuthToken sends several events of one service of a device in one Kafka write, in their
// order. Each event is checked and built as by HandleDeviceEventWithAuthToken; one that fails sends none. A failed
// write can leave a part of the events written (see kafka.BatchProducer); its error wraps ErrKafkaProduce. Not
// supported with PublishToPostgres.
func (this *Connector) HandleDeviceEventsWithAuthToken(token security.JwtToken, deviceId string, serviceId string, eventMsgs []EventMsg, qos Qos) error {
	if len(eventMsgs) == 0 {
		return nil
	}
	device, service, cache, err := this.resolveDeviceService(token, deviceId, serviceId)
	if err != nil {
		return err
	}
	records := make([]kafka.Message, len(eventMsgs))
	for i, msg := range eventMsgs {
		envelope, timestamp, err := this.eventEnvelope(token, deviceId, device, service, cache, msg)
		if err != nil {
			return fmt.Errorf("event %d: %w", i, err)
		}
		if records[i], err = envelopeRecord(envelope, timestamp); err != nil {
			return fmt.Errorf("event %d: %w", i, err)
		}
	}
	return this.sendEventRecords(token, serviceId, records, qos)
}

// HandleDeviceCorrectionsWithAuthToken sends several corrections of one service of a device in one Kafka write, in
// their order. Each correction is checked and built as by HandleDeviceCorrectionWithAuthToken; one that fails sends
// none. A failed write can leave a part of the corrections written (see kafka.BatchProducer); its error wraps
// ErrKafkaProduce. Not supported with PublishToPostgres.
func (this *Connector) HandleDeviceCorrectionsWithAuthToken(token security.JwtToken, deviceId string, serviceId string, corrections []CorrectionMsg, qos Qos) error {
	if len(corrections) == 0 {
		return nil
	}
	device, service, cache, err := this.resolveDeviceService(token, deviceId, serviceId)
	if err != nil {
		return err
	}
	records := make([]kafka.Message, len(corrections))
	for i, correction := range corrections {
		envelope, timestamp, err := this.correctionEnvelope(token, deviceId, device, service, cache, correction)
		if err != nil {
			return fmt.Errorf("correction %d: %w", i, err)
		}
		if records[i], err = envelopeRecord(envelope, timestamp); err != nil {
			return fmt.Errorf("correction %d: %w", i, err)
		}
	}
	return this.sendEventRecords(token, serviceId, records, qos)
}

// envelopeRecord is the Kafka message of an envelope, keyed by its device like in sendEventEnvelope.
func envelopeRecord(envelope model.Envelope, timestamp time.Time) (kafka.Message, error) {
	value, err := json.Marshal(envelope)
	if err != nil {
		return kafka.Message{}, err
	}
	return kafka.Message{Key: envelope.DeviceId, Value: value, Time: timestamp}, nil
}

// sendEventRecords writes the records to the topic of the service with the batch producer of qos. Kafka errors are
// handled as in sendEventEnvelope.
func (this *Connector) sendEventRecords(token security.JwtToken, serviceId string, records []kafka.Message, qos Qos) error {
	if this.Config.PublishToPostgres {
		return errors.New("batches are not supported with PublishToPostgres")
	}
	pl, err := token.GetPayload()
	if err != nil {
		return err
	}
	producer, err := this.GetProducer(qos)
	if err != nil {
		this.Config.GetLogger().Error("unable to get kafka producer", "error", err)
		return err
	}
	batchProducer, ok := producer.(kafka.BatchProducer)
	if !ok {
		return fmt.Errorf("the producer of qos=%d cannot write batches", qos)
	}
	serviceTopic := model.ServiceIdToTopic(serviceId)
	kafkaStart := time.Now()
	kafkaErr := batchProducer.ProduceBatch(serviceTopic, records)
	statistics.KafkaWrite(time.Since(kafkaStart), pl.UserId)
	if kafkaErr == nil {
		return nil
	}
	if this.Config.FatalKafkaError {
		this.Config.GetLogger().Error("FATAL: unable to produce events to kafka", "error", kafkaErr)
		log.Fatal("FATAL: while producing for topic: '", serviceTopic, "' :", kafkaErr)
	}
	this.Config.GetLogger().Error("unable to produce events to service topic", "error", kafkaErr, "topic", serviceTopic, "count", len(records))
	return fmt.Errorf("%w: %w", ErrKafkaProduce, kafkaErr)
}
