Library to create a platform-connector to handle a protocol which communicates with devices.

A connector built with this library does two things: it delivers device events to the platform (Kafka, optionally
Postgres), and it passes commands from the platform to the devices and their answers back. The library takes care of
tokens, the lookup of devices and device types, message validation and the Kafka topics; the connector itself only
speaks the device protocol.

## Getting started

1. Build the config with `DefaultConfig()` and set the fields that depend on the deployment (see below).
2. Create the connector with `New(config)`.
3. Set exactly one command handler: `SetDeviceCommandHandler` or `SetAsyncCommandHandler`.
4. Choose how commands reach the connector (see [Commands](#commands)).
5. Call `Start(ctx, qos...)`. It creates the Kafka producers for the given qos levels (all three if none is given)
   and starts the command consumers.
6. Send device events with the `Handle...Event` functions.

A complete, compiled example is in [example_test.go](example_test.go).

## Config

`DefaultConfig()` returns the values that are the same for every connector: cache expirations, Kafka batching and
compression, validation, topic names and notification handling. These fields stay empty and are set by the connector:

| Field | Meaning |
|---|---|
| `KafkaUrl`, `KafkaGroupName` | Kafka bootstrap address and the consumer group of this connector |
| `DeviceRepoUrl`, `PermissionsV2Url` | device-repository and permissions-v2 |
| `AuthEndpoint`, `AuthClientId`, `AuthClientSecret` | Keycloak and the connector's client |
| `AuthAssertionKeys` | PEM of the EC P-256 key(s) for the JWT authorization grant; empty uses the legacy token exchange |
| `IotCacheUrl` | memcached for devices and device types; empty uses an in-process cache only |
| `TokenCacheUrl` | memcached for user tokens, only for the legacy token exchange; empty caches no tokens |
| `NotificationUrl` | notifier; empty logs a warning instead of notifying the device owner |
| `Protocol` / `HttpCommandConsumerPort` | how commands arrive, see [Commands](#commands) |

Optional: `DeveloperNotificationUrl`, `PublishToPostgres` with the `Postgres...` fields, `EventTimeProvider`
(extracts the event time from a message, default is the time of receipt) and `Logger`.

`New` uses the config as given and fills no empty fields, so a connector that builds its config without
`DefaultConfig()` behaves as before. `LoadConfig` reads a config from a JSON file and environment variables.

## Commands

### Handler

A connector has exactly one command handler; setting the second one panics.

| | `DeviceCommandHandler` | `AsyncCommandHandler` |
|---|---|---|
| Set with | `SetDeviceCommandHandler` | `SetAsyncCommandHandler` |
| Answer of the device | returned by the handler | arrives later, e.g. on an MQTT topic |
| Command response | sent by the library | sent by the connector with `HandleCommandResponse(commandRequest, response, qos)` |
| Use when | the device answers within the call (request/response protocols such as HTTP) | the protocol is asynchronous |

Both handlers are called concurrently and get a `context.Context`: the request context for commands received over
HTTP, the consumer context for commands from Kafka. For HTTP the context ends when the handler returns, so work that
outlives the call needs its own context, for example `context.WithoutCancel(ctx)`.

`HandleCommandResponse` sends the answer to `Metadata.ResponseTo` of the command, or to `KafkaResponseTopic` if
that is empty. Commands with the optimistic completion strategy expect no answer.

### How commands arrive

At least one of these has to be set, otherwise `Start` returns an error. They can be combined.

| Way | Set by | What happens |
|---|---|---|
| Kafka | `Config.Protocol` | a Kafka consumer reads the topic named like the protocol |
| HTTP, own server | `Config.HttpCommandConsumerPort` | the library starts an HTTP server on that port, commands arrive as `POST /commands` |
| HTTP, connector's server | `connector.HttpCommandHandler()` | returns an `http.Handler` to mount in the connector's own server, e.g. `mux.Handle("POST /commands", ...)`; call it before `Start` |

`"-"` counts as unset for `Protocol` and `HttpCommandConsumerPort`. Setting `Protocol` therefore always starts a
Kafka consumer, even if commands also arrive over HTTP.

If `DeviceTypeTopic` is set (the default is `device-types`), another Kafka consumer invalidates cached device types
on change.

## Events

Each event names device and service either by platform id or by the local id the protocol knows them by. The keys
of an `EventMsg` are the segment names of the device type's protocol.

| Function | Device and service by |
|---|---|
| `HandleDeviceEvent`, `HandleDeviceEventWithAuthToken` | platform ids |
| `HandleDeviceRefEvent`, `HandleDeviceRefEventWithAuthToken` | local ids |
| `HandleDeviceIdentEvent`, `HandleDeviceIdentEventWithAuthToken` | platform id or local id, whichever is set |
| `HandleDeviceEventsWithAuthToken` | platform ids, several events in one Kafka write |
| `HandleDeviceCorrectionWithAuthToken`, `HandleDeviceCorrectionsWithAuthToken` | platform ids, correction of a stored value |

The variants without token take the device owner's username and password and get the token themselves. Unless
`FatalKafkaError` is set, a failed Kafka write returns an error wrapping `ErrKafkaProduce`.

## Further API

These are for connectors that need more than the flow above; a simple connector does not call them.

| | Use |
|---|---|
| `Security()` | the connector's own token and user tokens, e.g. to check a device login |
| `IotCache` | cached reads of devices, device types and protocols, with `IotCache.WithToken(token)` |
| `Iot()` | uncached client for device-repository and permissions |
| `InitProducer`, `StartConsumer` | the two halves of `Start`, for connectors that need to do something in between |
| `GetProducer` | the Kafka producer of a qos level, for topics of the connector's own |
| `ValidateMsg`, `CleanMsg` | validate or clean a message against a service |
| `HandleClientError`, `HandleDeviceError`, `HandleCommandError`, `SendNotification` | notify the device owner |
