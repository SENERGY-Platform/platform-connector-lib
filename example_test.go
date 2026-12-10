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

package platform_connector_lib_test

import (
	"context"
	"log"
	"net/http"

	platform_connector_lib "github.com/SENERGY-Platform/platform-connector-lib"
	"github.com/SENERGY-Platform/platform-connector-lib/model"
)

// A connector that receives commands in its own HTTP server and sends an event on behalf of a device.
// The example is compiled, not run: it needs Kafka, Keycloak and the device-repository.
func Example() {
	ctx := context.Background()

	config := platform_connector_lib.DefaultConfig()
	config.KafkaUrl = "kafka:9092"
	config.KafkaGroupName = "my-connector"
	config.DeviceRepoUrl = "http://device-repository:8080"
	config.PermissionsV2Url = "http://permv2.permissions:8080"
	config.AuthEndpoint = "http://keycloak:8080"
	config.AuthClientId = "my-connector"
	config.AuthClientSecret = "secret"
	config.IotCacheUrl = []string{"memcached:11211"}
	config.NotificationUrl = "http://notifier:5000"

	connector, err := platform_connector_lib.New(config)
	if err != nil {
		log.Fatal(err)
	}

	// deviceUri and serviceUri are the local ids the protocol knows the device and service by
	connector.SetDeviceCommandHandler(func(ctx context.Context, deviceId string, deviceUri string, serviceId string, serviceUri string, requestMsg platform_connector_lib.CommandRequestMsg) (platform_connector_lib.CommandResponseMsg, platform_connector_lib.Qos, error) {
		// send requestMsg to the device and return its answer
		return platform_connector_lib.CommandResponseMsg{"data": `{"status": "ok"}`}, platform_connector_lib.Sync, nil
	})

	mux := http.NewServeMux()
	mux.Handle("POST /commands", connector.HttpCommandHandler()) // before Start: counts as the command way

	err = connector.Start(ctx, platform_connector_lib.Sync)
	if err != nil {
		log.Fatal(err)
	}

	// an event from a device, sent with the device owner's credentials;
	// the keys of the event message are the segment names of the device type's protocol
	token, err := connector.Security().GetUserToken("device-owner", "password", model.RemoteInfo{})
	if err != nil {
		log.Fatal(err)
	}
	_, err = connector.HandleDeviceRefEventWithAuthToken(token, "local-device-id", "local-service-id", platform_connector_lib.EventMsg{"data": `{"temperature": 21.5}`}, platform_connector_lib.Sync)
	if err != nil {
		log.Println(err)
	}

	log.Fatal(http.ListenAndServe(":8080", mux))
}
