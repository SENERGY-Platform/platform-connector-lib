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
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/SENERGY-Platform/models/go/models"
	"github.com/SENERGY-Platform/platform-connector-lib/kafka"
	"github.com/SENERGY-Platform/platform-connector-lib/security"
)

func TestCorrectionTimestamp(t *testing.T) {
	t1 := time.Date(2026, 3, 31, 22, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 4, 1, 22, 0, 0, 0, time.UTC)
	c := &Connector{}
	// The provider strips its protocol time key from a copy, not in place, as a provider may.
	// (The time field of an unmarshalled value is not part of this: it is content of the segment.)
	c.Config.EventTimeProvider = func(msg EventMsg) (EventMsg, time.Time) {
		ts, _ := time.Parse(time.RFC3339, msg["time"])
		out := EventMsg{}
		for k, v := range msg {
			if k != "time" {
				out[k] = v
			}
		}
		return out, ts
	}

	msg, got, err := c.correctionTimestamp(CorrectionMsg{Value: EventMsg{"time": t1.Format(time.RFC3339), "v": "1"}, Previous: EventMsg{"time": t2.Format(time.RFC3339), "v": "2"}})
	if err != nil || !got.Equal(t1) {
		t.Errorf("value must win: %v %v", got, err)
	}
	if _, ok := msg.Value["time"]; ok || msg.Value["v"] != "1" {
		t.Errorf("value must be the provider's result: %v", msg.Value)
	}
	if _, ok := msg.Previous["time"]; ok || msg.Previous["v"] != "2" {
		t.Errorf("previous must be the provider's result: %v", msg.Previous)
	}
	msg, got, err = c.correctionTimestamp(CorrectionMsg{Previous: EventMsg{"time": t2.Format(time.RFC3339)}})
	if err != nil || !got.Equal(t2) {
		t.Errorf("delete must use previous: %v %v", got, err)
	}
	if len(msg.Value) != 0 {
		t.Errorf("delete must keep an empty value: %v", msg.Value)
	}
	if _, _, err = c.correctionTimestamp(CorrectionMsg{}); err == nil {
		t.Error("expected error without value and previous")
	}
}

func TestCorrectionRejectedWithPostgres(t *testing.T) {
	c := &Connector{}
	c.Config.PublishToPostgres = true
	if err := c.HandleDeviceCorrectionWithAuthToken("", "d", "s", CorrectionMsg{Value: EventMsg{"a": "b"}}, Sync); err == nil {
		t.Error("expected error")
	}
}

type recordingProducer struct {
	topic, key, msg string
}

func (this *recordingProducer) Produce(topic string, msg string) error {
	return this.ProduceWithKey(topic, msg, "")
}

func (this *recordingProducer) ProduceWithKey(topic string, msg string, key string) error {
	this.topic, this.msg, this.key = topic, msg, key
	return nil
}

func (this *recordingProducer) ProduceWithTimestamp(topic string, msg string, key string, _ time.Time) error {
	return this.ProduceWithKey(topic, msg, key)
}

// previous mirrors the envelope: {"value": <previous>}, with the time field of the value as the protocol message
// carries it. The EventTimeProvider only removes its own key ("t" here), not the time field of the value.
func TestCorrectionEnvelopePreviousMirrorsValue(t *testing.T) {
	const protocolId, segmentId, serviceId, deviceId = "urn:p", "urn:seg", "urn:infai:ses:service:s", "urn:d"
	service := models.Service{Id: serviceId, LocalId: "l", ProtocolId: protocolId, Outputs: []models.Content{{
		ProtocolSegmentId: segmentId,
		Serialization:     models.JSON,
		ContentVariable: models.ContentVariable{Name: "reading", Type: models.Structure, SubContentVariables: []models.ContentVariable{
			{Name: "value", Type: models.Float},
			{Name: "unit", Type: models.String},
			{Name: "time", Type: models.String},
		}},
	}}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/devices/"):
			_ = json.NewEncoder(w).Encode(models.Device{Id: deviceId, DeviceTypeId: "urn:dt"})
		case strings.HasPrefix(r.URL.Path, "/device-types/"):
			_ = json.NewEncoder(w).Encode(models.DeviceType{Id: "urn:dt", Services: []models.Service{service}})
		default:
			_ = json.NewEncoder(w).Encode(models.Protocol{Id: protocolId, ProtocolSegments: []models.ProtocolSegment{{Id: segmentId, Name: "data"}}})
		}
	}))
	defer srv.Close()
	c, err := New(Config{KafkaUrl: "unused:9092", DeviceRepoUrl: srv.URL, DeviceExpiration: 30, DeviceTypeExpiration: 30,
		EventTimeProvider: func(msg EventMsg) (EventMsg, time.Time) {
			ts, _ := time.Parse(time.RFC3339, msg["t"])
			delete(msg, "t")
			return msg, ts
		}})
	if err != nil {
		t.Fatal(err)
	}
	producer := &recordingProducer{}
	c.producer = map[Qos]kafka.ProducerInterface{Sync: producer}
	payload := base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"user"}`))
	token := security.JwtToken("Bearer h." + payload + ".s")

	const at = "2026-11-01T00:00:00Z"
	body := func(v float64) string {
		return fmt.Sprintf(`{"value":%v,"unit":"kWh","time":"%s"}`, v, at)
	}
	var got map[string]interface{}

	err = c.HandleDeviceCorrectionWithAuthToken(token, deviceId, serviceId, CorrectionMsg{
		Value:    EventMsg{"data": body(12350), "t": at},
		Previous: EventMsg{"data": body(12345.6), "t": at},
		Source:   "meter-extractor/jobs/j",
	}, Sync)
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal([]byte(producer.msg), &got); err != nil {
		t.Fatal(err)
	}
	want := `{"correction":{"previous":{"value":{"reading":{"time":"` + at + `","unit":"kWh","value":12345.6}}},"source":"meter-extractor/jobs/j"},"device_id":"urn:d","service_id":"urn:infai:ses:service:s","value":{"reading":{"time":"` + at + `","unit":"kWh","value":12350}}}`
	b, _ := json.Marshal(got)
	if string(b) != want {
		t.Errorf("replacement:\n got %s\nwant %s", b, want)
	}

	// a deletion: value null, same previous shape
	err = c.HandleDeviceCorrectionWithAuthToken(token, deviceId, serviceId, CorrectionMsg{
		Previous: EventMsg{"data": body(12345.6), "t": at},
	}, Sync)
	if err != nil {
		t.Fatal(err)
	}
	got = nil
	if err = json.Unmarshal([]byte(producer.msg), &got); err != nil {
		t.Fatal(err)
	}
	if v, ok := got["value"]; !ok || v != nil {
		t.Errorf("deletion must send value null: %s", producer.msg)
	}
	prev := got["correction"].(map[string]interface{})["previous"].(map[string]interface{})
	reading := prev["value"].(map[string]interface{})["reading"].(map[string]interface{})
	if len(prev) != 1 || reading["time"] != at || reading["value"] != 12345.6 {
		t.Errorf("deletion previous: %s", producer.msg)
	}
}
