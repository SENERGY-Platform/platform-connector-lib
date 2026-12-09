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
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/SENERGY-Platform/models/go/models"
	"github.com/SENERGY-Platform/platform-connector-lib/kafka"
	"github.com/SENERGY-Platform/platform-connector-lib/security"
	kafkago "github.com/segmentio/kafka-go"
)

// batchProducer records the batches it is given and the single messages, which the batch handlers must not use.
type batchProducer struct {
	recordingProducer
	singles int
	topic   string
	batches [][]kafka.Message
	err     error
}

func (this *batchProducer) ProduceWithTimestamp(topic string, msg string, key string, ts time.Time) error {
	this.singles++
	return this.recordingProducer.ProduceWithTimestamp(topic, msg, key, ts)
}

func (this *batchProducer) ProduceBatch(topic string, messages []kafka.Message) error {
	this.topic = topic
	this.batches = append(this.batches, messages)
	return this.err
}

const batchDeviceId, batchServiceId = "urn:d", "urn:infai:ses:service:s"

// newBatchTestConnector returns a connector whose device repository knows one device with one service that reads
// {"value": <float>} from the segment "data", and whose time provider takes the time from the key "t".
func newBatchTestConnector(t *testing.T) (*Connector, security.JwtToken) {
	const protocolId, segmentId = "urn:p", "urn:seg"
	service := models.Service{Id: batchServiceId, LocalId: "l", ProtocolId: protocolId, Outputs: []models.Content{{
		ProtocolSegmentId: segmentId,
		Serialization:     models.JSON,
		ContentVariable: models.ContentVariable{Name: "reading", Type: models.Structure, SubContentVariables: []models.ContentVariable{
			{Name: "value", Type: models.Float},
		}},
	}}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/devices/"):
			_ = json.NewEncoder(w).Encode(models.Device{Id: batchDeviceId, DeviceTypeId: "urn:dt"})
		case strings.HasPrefix(r.URL.Path, "/device-types/"):
			_ = json.NewEncoder(w).Encode(models.DeviceType{Id: "urn:dt", Services: []models.Service{service}})
		default:
			_ = json.NewEncoder(w).Encode(models.Protocol{Id: protocolId, ProtocolSegments: []models.ProtocolSegment{{Id: segmentId, Name: "data"}}})
		}
	}))
	t.Cleanup(srv.Close)
	c, err := New(Config{KafkaUrl: "unused:9092", DeviceRepoUrl: srv.URL, DeviceExpiration: 30, DeviceTypeExpiration: 30,
		EventTimeProvider: func(msg EventMsg) (EventMsg, time.Time) {
			ts, _ := time.Parse(time.RFC3339, msg["t"])
			delete(msg, "t")
			return msg, ts
		}})
	if err != nil {
		t.Fatal(err)
	}
	payload := base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"user"}`))
	return c, security.JwtToken("Bearer h." + payload + ".s")
}

func batchEvent(minute int, value string) EventMsg {
	return EventMsg{"data": `{"value":` + value + `}`, "t": fmt.Sprintf("2026-11-01T00:%02d:00Z", minute)}
}

// Each record of a batch is the message the single call sends for the same event: same topic, key, body and time,
// in the order given, in one ProduceBatch call.
func TestHandleDeviceEventsMatchesSingleEvents(t *testing.T) {
	c, token := newBatchTestConnector(t)
	producer := &batchProducer{}
	c.producer = map[Qos]kafka.ProducerInterface{Sync: producer}

	events := []EventMsg{batchEvent(0, "1.5"), batchEvent(15, "2"), batchEvent(30, "3.25")}
	if err := c.HandleDeviceEventsWithAuthToken(token, batchDeviceId, batchServiceId, events, Sync); err != nil {
		t.Fatal(err)
	}
	if producer.singles != 0 || len(producer.batches) != 1 || len(producer.batches[0]) != 3 {
		t.Fatalf("expected one batch of 3 and no single message, got %d singles, %d batches", producer.singles, len(producer.batches))
	}
	if producer.topic != "urn_infai_ses_service_s" {
		t.Errorf("topic %s", producer.topic)
	}
	for i, value := range []string{"1.5", "2", "3.25"} {
		if err := c.HandleDeviceEventWithAuthToken(token, batchDeviceId, batchServiceId, batchEvent(i*15, value), Sync); err != nil {
			t.Fatal(err)
		}
		got := producer.batches[0][i]
		if string(got.Value) != producer.msg || got.Key != producer.key {
			t.Errorf("event %d: batch record %s (key %s), single message %s (key %s)", i, got.Value, got.Key, producer.msg, producer.key)
		}
		if want := time.Date(2026, 11, 1, 0, i*15, 0, 0, time.UTC); !got.Time.Equal(want) {
			t.Errorf("event %d: time %s, want %s", i, got.Time, want)
		}
	}
}

func TestHandleDeviceCorrectionsMatchesSingleCorrections(t *testing.T) {
	c, token := newBatchTestConnector(t)
	producer := &batchProducer{}
	c.producer = map[Qos]kafka.ProducerInterface{Sync: producer}

	corrections := func() []CorrectionMsg {
		return []CorrectionMsg{
			{Value: batchEvent(0, "5"), Previous: batchEvent(0, "4"), Source: "s"},
			{Previous: batchEvent(15, "7"), Source: "s"},
		}
	}
	if err := c.HandleDeviceCorrectionsWithAuthToken(token, batchDeviceId, batchServiceId, corrections(), Sync); err != nil {
		t.Fatal(err)
	}
	if producer.singles != 0 || len(producer.batches) != 1 || len(producer.batches[0]) != 2 {
		t.Fatalf("expected one batch of 2 and no single message, got %d singles, %d batches", producer.singles, len(producer.batches))
	}
	for i, correction := range corrections() {
		if err := c.HandleDeviceCorrectionWithAuthToken(token, batchDeviceId, batchServiceId, correction, Sync); err != nil {
			t.Fatal(err)
		}
		got := producer.batches[0][i]
		if string(got.Value) != producer.msg || got.Key != producer.key {
			t.Errorf("correction %d: batch record %s, single message %s", i, got.Value, producer.msg)
		}
		if want := time.Date(2026, 11, 1, 0, i*15, 0, 0, time.UTC); !got.Time.Equal(want) {
			t.Errorf("correction %d: time %s, want %s", i, got.Time, want)
		}
	}
}

// An event that cannot be built stops the batch before anything is written.
func TestHandleDeviceEventsSendsNothingOnInvalidEvent(t *testing.T) {
	c, token := newBatchTestConnector(t)
	producer := &batchProducer{}
	c.producer = map[Qos]kafka.ProducerInterface{Sync: producer}

	events := []EventMsg{batchEvent(0, "1"), {"data": `not json`, "t": "2026-11-01T00:15:00Z"}}
	if err := c.HandleDeviceEventsWithAuthToken(token, batchDeviceId, batchServiceId, events, Sync); err == nil {
		t.Fatal("expected an error")
	}
	if len(producer.batches) != 0 || producer.singles != 0 {
		t.Fatalf("expected nothing written, got %d batches, %d singles", len(producer.batches), producer.singles)
	}
}

func TestHandleDeviceEventsReturnsKafkaErrorAsErrKafkaProduce(t *testing.T) {
	c, token := newBatchTestConnector(t)
	cause := kafkago.LeaderNotAvailable
	c.producer = map[Qos]kafka.ProducerInterface{Sync: &batchProducer{err: cause}}

	err := c.HandleDeviceEventsWithAuthToken(token, batchDeviceId, batchServiceId, []EventMsg{batchEvent(0, "1")}, Sync)
	if !errors.Is(err, ErrKafkaProduce) || !errors.Is(err, cause) {
		t.Fatalf("expected ErrKafkaProduce wrapping the cause, got %v", err)
	}
}

func TestHandleDeviceEventsRejected(t *testing.T) {
	t.Run("producer without batches", func(t *testing.T) {
		c, token := newBatchTestConnector(t)
		c.producer = map[Qos]kafka.ProducerInterface{Sync: &recordingProducer{}}
		if err := c.HandleDeviceEventsWithAuthToken(token, batchDeviceId, batchServiceId, []EventMsg{batchEvent(0, "1")}, Sync); err == nil {
			t.Fatal("expected an error")
		}
	})
	t.Run("postgres", func(t *testing.T) {
		c, token := newBatchTestConnector(t)
		c.Config.PublishToPostgres = true
		producer := &batchProducer{}
		c.producer = map[Qos]kafka.ProducerInterface{Sync: producer}
		if err := c.HandleDeviceEventsWithAuthToken(token, batchDeviceId, batchServiceId, []EventMsg{batchEvent(0, "1")}, Sync); err == nil {
			t.Fatal("expected an error")
		}
		if len(producer.batches) != 0 {
			t.Fatal("expected nothing written")
		}
	})
}
