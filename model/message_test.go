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

package model

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestEnvelopeWithoutCorrection(t *testing.T) {
	b, err := json.Marshal(Envelope{DeviceId: "d", ServiceId: "s", Value: map[string]interface{}{"v": 1.5}})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), "correction") {
		t.Errorf("unexpected correction in %s", b)
	}
}

func TestEnvelopeWithCorrection(t *testing.T) {
	b, err := json.Marshal(Envelope{
		DeviceId: "d", ServiceId: "s",
		Value:      map[string]interface{}{"v": 2.0},
		Correction: &Correction{Previous: map[string]interface{}{"value": map[string]interface{}{"v": 1.0, "time": "2026-11-01T00:00:00Z"}}, Source: "meter-extractor/jobs/1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]interface{}
	if err = json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	c := got["correction"].(map[string]interface{})
	prev := c["previous"].(map[string]interface{})
	prevValue, _ := prev["value"].(map[string]interface{})
	if c["source"] != "meter-extractor/jobs/1" || len(prev) != 1 || prevValue["v"] != 1.0 || prevValue["time"] != "2026-11-01T00:00:00Z" {
		t.Errorf("unexpected correction in %s", b)
	}
}

func TestEnvelopeDeleteSendsNullValue(t *testing.T) {
	b, err := json.Marshal(Envelope{DeviceId: "d", ServiceId: "s", Correction: &Correction{}})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `"value":null`) || !strings.Contains(string(b), `"correction":{}`) {
		t.Errorf("unexpected %s", b)
	}
}
