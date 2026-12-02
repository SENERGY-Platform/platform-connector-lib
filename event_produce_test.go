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
	"errors"
	"testing"
	"time"

	"github.com/SENERGY-Platform/platform-connector-lib/kafka"
	"github.com/SENERGY-Platform/platform-connector-lib/model"
	kafkago "github.com/segmentio/kafka-go"
)

type failingProducer struct {
	err error
}

func (this failingProducer) Produce(string, string) error { return this.err }

func (this failingProducer) ProduceWithKey(string, string, string) error { return this.err }

func (this failingProducer) ProduceWithTimestamp(string, string, string, time.Time) error {
	return this.err
}

// A partition without a leader stays that way until its broker is back. With
// FatalKafkaError off, the write error has to reach the caller, marked as a
// produce failure so it can be told apart from a bad message (SNRGY-4698).
func TestSendEventEnvelopeReturnsKafkaErrorAsErrKafkaProduce(t *testing.T) {
	cause := kafkago.LeaderNotAvailable
	connector := &Connector{
		Config:   Config{FatalKafkaError: false},
		producer: map[Qos]kafka.ProducerInterface{Sync: failingProducer{err: cause}},
	}

	err := connector.sendEventEnvelope(model.Envelope{DeviceId: "d", ServiceId: "urn:infai:ses:service:s"}, Sync, model.Service{}, "user", time.Now())

	if !errors.Is(err, ErrKafkaProduce) {
		t.Fatalf("expected ErrKafkaProduce, got %v", err)
	}
	if !errors.Is(err, cause) {
		t.Fatalf("expected the kafka cause to stay reachable, got %v", err)
	}
}
