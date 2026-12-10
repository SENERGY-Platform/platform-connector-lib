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
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/SENERGY-Platform/platform-connector-lib/model"
)

type commandCtxKey struct{}

func newCommandTestConnector() *Connector {
	return &Connector{
		Config:   Config{Logger: slog.New(slog.DiscardHandler)},
		security: failingAccessSecurity{},
	}
}

func commandRequestWithContextValue(t *testing.T, responseTo string) *http.Request {
	t.Helper()
	body := `{
		"request": {"input": {"data": "on"}},
		"metadata": {
			"device": {"id": "device-1", "local_id": "local-device-1"},
			"service": {"id": "service-1", "local_id": "local-service-1"},
			"response_to": "` + responseTo + `"
		}
	}`
	ctx := context.WithValue(context.Background(), commandCtxKey{}, "from-request")
	return httptest.NewRequestWithContext(ctx, http.MethodPost, "/commands", strings.NewReader(body))
}

func TestHttpCommandHandlerPassesRequestContextToDeviceCommandHandlerAndSendsResponse(t *testing.T) {
	received := make(chan []byte, 1)
	responseServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		received <- body
	}))
	defer responseServer.Close()

	connector := newCommandTestConnector()
	var gotValue any
	var gotDeviceUri, gotServiceUri string
	connector.SetDeviceCommandHandler(func(ctx context.Context, deviceId string, deviceUri string, serviceId string, serviceUri string, requestMsg CommandRequestMsg) (CommandResponseMsg, Qos, error) {
		gotValue = ctx.Value(commandCtxKey{})
		gotDeviceUri, gotServiceUri = deviceUri, serviceUri
		return CommandResponseMsg{"data": "done"}, Sync, nil
	})

	recorder := httptest.NewRecorder()
	connector.HttpCommandHandler().ServeHTTP(recorder, commandRequestWithContextValue(t, responseServer.URL))

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d: %s", recorder.Code, http.StatusOK, recorder.Body.String())
	}
	if gotValue != "from-request" {
		t.Errorf("device command handler did not get the request context, value = %v", gotValue)
	}
	if gotDeviceUri != "local-device-1" || gotServiceUri != "local-service-1" {
		t.Errorf("device command handler got deviceUri=%q serviceUri=%q, want the local ids", gotDeviceUri, gotServiceUri)
	}
	response := model.ProtocolMsg{}
	select {
	case body := <-received:
		if err := json.Unmarshal(body, &response); err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no command response sent to response_to")
	}
	if response.Response.Output["data"] != "done" {
		t.Errorf("response output = %v, want the device command handler's answer", response.Response.Output)
	}
}

func TestHttpCommandHandlerPassesRequestContextToAsyncCommandHandler(t *testing.T) {
	connector := newCommandTestConnector()
	var gotValue any
	var gotInput CommandRequestMsg
	connector.SetAsyncCommandHandler(func(ctx context.Context, commandRequest model.ProtocolMsg, requestMsg CommandRequestMsg, t time.Time) error {
		gotValue = ctx.Value(commandCtxKey{})
		gotInput = requestMsg
		return nil
	})

	recorder := httptest.NewRecorder()
	connector.HttpCommandHandler().ServeHTTP(recorder, commandRequestWithContextValue(t, ""))

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d: %s", recorder.Code, http.StatusOK, recorder.Body.String())
	}
	if gotValue != "from-request" {
		t.Errorf("async command handler did not get the request context, value = %v", gotValue)
	}
	if gotInput["data"] != "on" {
		t.Errorf("async command handler got input %v", gotInput)
	}
}

func TestStartConsumerAcceptsHttpCommandHandlerAsOnlyCommandWay(t *testing.T) {
	connector := newCommandTestConnector()
	connector.SetAsyncCommandHandler(func(ctx context.Context, commandRequest model.ProtocolMsg, requestMsg CommandRequestMsg, t time.Time) error {
		return nil
	})
	connector.HttpCommandHandler()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := connector.StartConsumer(ctx); err != nil {
		t.Fatalf("StartConsumer with only HttpCommandHandler: %v", err)
	}
}

func TestStartConsumerRejectsConnectorWithoutCommandWay(t *testing.T) {
	connector := newCommandTestConnector()
	connector.SetAsyncCommandHandler(func(ctx context.Context, commandRequest model.ProtocolMsg, requestMsg CommandRequestMsg, t time.Time) error {
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := connector.StartConsumer(ctx); err == nil {
		t.Fatal("StartConsumer without Protocol, HttpCommandConsumerPort or HttpCommandHandler returned no error")
	}
}

func TestNewAcceptsDefaultConfigWithoutExternalServices(t *testing.T) {
	config := DefaultConfig()
	config.Logger = slog.New(slog.DiscardHandler)
	connector, err := New(config)
	if err != nil {
		t.Fatalf("New(DefaultConfig()): %v", err)
	}
	if _, err := time.ParseDuration(connector.Config.KafkaConsumerMaxWait); err != nil {
		t.Errorf("KafkaConsumerMaxWait %q is no duration: %v", connector.Config.KafkaConsumerMaxWait, err)
	}
	if _, err := time.ParseDuration(connector.Config.IotCacheTimeout); err != nil {
		t.Errorf("IotCacheTimeout %q is no duration: %v", connector.Config.IotCacheTimeout, err)
	}
}
