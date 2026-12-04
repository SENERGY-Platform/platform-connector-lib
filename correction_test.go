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
	"testing"
	"time"
)

func TestCorrectionTimestamp(t *testing.T) {
	t1 := time.Date(2026, 3, 31, 22, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 4, 1, 22, 0, 0, 0, time.UTC)
	c := &Connector{}
	// The provider strips its segment from a copy, not in place, as a provider may.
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
