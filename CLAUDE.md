# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

An Otoroshi admin extension that puts event brokers (Kafka, RabbitMQ, Pulsar, Redis pub/sub and
streams, MQTT, ActiveMQ Artemis)
behind Otoroshi routes: an `EventBrokerConnection` entity, and plugins that publish over HTTP and
consume as newline-delimited JSON, server-sent events or websockets.

**Requirements**: JDK 17+, Scala 3 (`scalaVersion` in `build.sbt`), Otoroshi 18 (provided). Docker for
the integration tests.

## Build Commands

The front of Events Studio (`ui/events-studio`, node 24) is built before the assembly: `mise run assembly`,
or `npm install && npm run build` there, then `sbt assembly`.

```bash
sbt compile
sbt test                                   # unit + integration suites (sequential)
sbt "testOnly *KafkaSuite"                 # one suite
sbt "testOnly *KafkaSuite -- *partition*"  # tests of a suite matching a glob (MUnit filter)
sbt assembly                               # target/scala-3.8.4/otoroshi-event-brokers-extension-assembly_3-dev.jar
./rebuild.sh                               # assembly, linked into ../otoroshi/otoroshi/lib, hot reloaded
docker compose up -d                       # every broker on its default port, for manual testing
```

The released jar is the **assembly**: amqp-client and the shaded HiveMQ mqtt client (with rxjava2) are
shipped in it, while the Kafka
(pekko-connectors-kafka), Pulsar (pulsar4s), Redis (lettuce) and Artemis (artemis core client) clients come
from Otoroshi's classpath.

## Architecture

Sources live in `src/main/scala/com/cloud/apim/otoroshi/extensions/eventbrokers/`:

- **extension.scala** - `EventBrokersExtension` (`AdminExtension`): entity registration, state synced
  from the datastore in `syncStates`, backoffice assets (the UI page is inlined into `extension.js`)
- **entities/connections.scala** - `EventBrokerConnection` (kind + raw `settings` JSON, read lazily as
  `typedSettings`), its admin API resource (the `writeValidator` refuses settings that do not fit the
  kind) and its datastore. The entity format stays lenient on purpose: a stored connection with wrong
  settings must stay listed to be fixed. In json the kind is `broker`, never `kind`: otoroshi's admin api
  overwrites `kind` with the resource kind on everything it serves (`brokerOf` still reads an old `kind`)
- **entities/settings.scala** - one settings case class per kind (`KafkaSettings`, `RabbitMQSettings`,
  `PulsarSettings`, `RedisSettings`, `MqttSettings`, `ArtemisSettings`), read with `Fields`: snake_case, every error
  collected with its path, unknown fields refused, format checks skipped for `${vault://...}` values.
  `BrokerSettings.template(kind)` is what `_template?broker=` and the backoffice form start from. A new
  setting goes in the case class, its `read`, its `json`, the form (`EventBrokerConnectionsPage.js`),
  `SettingsSuite`, and `ui/events-studio/src/lib/brokers.js` when it deserves a field of its own there
- **entities/kafkaproperties.scala** - `KafkaProperties`: the raw client properties and the login modules a
  kafka connection may set (`kafka.allow-unsafe-properties` lifts it), checked by `KafkaSettings.read` and
  again by the client, once the vaults are resolved
- **admin.scala** - `AdminCall`: the rights of the caller of an admin route. Every admin route of
  extension.scala reads its entity through them (`connectionRoute`, `readsConnection`, ...)
- **manager.scala** - `ConnectionManager`, owned by the extension and fed by `syncStates`: one
  `ConnectionSlot` per connection, holding the `ConnectionHandle` serving requests and, while new
  settings connect, the next one (make before break). A handle connects in the background with backoff,
  healthchecks its client periodically (rebuilds it after too many failures), and once retired closes
  its client when the `ClientLease`s handed out are released or after the grace period. Plugins only
  ever `acquire` a lease (and release it, `lease.releasing(source)`); they never build a client. What
  belongs to an entity acquires with its location: `acquire(id, location)` refuses the connection of
  another tenant (`*` is shared), and `acquire(id, None)`, for what is not saved yet, gives the shared
  ones only
- **tls.scala** - `TlsMaterial`: what the `tls` settings of a connection name in the Otoroshi certificate
  store (by id or dn), as key / trust managers, an `SSLContext`, pem, or files of the client's own
  (`TlsFiles`, deleted on close). Every client gets its tls from there
- **webhooks.scala** - `WebhookManager` (fed with the enabled `EventBrokerWebhook`s by `syncStates`, one
  `WebhookRunner` each) and `WebhookLocks`: a runner delivers while its node holds the webhook's lock
  (always alone, in the shared redis in a cluster, never in a cluster without it). A runner subscribes
  through a `ClientLease`, posts each event (`WebhookRequest`), retries with backoff, dead-letters or
  alerts, then acks. **entities/webhooks.scala** holds the entity, read with `Fields`
- **tryout.scala** - `ConnectionTryout`: the `_publish` and `_peek` admin routes of a connection
- **integrations.scala** - what the data exporter (`plugins/exporter.scala`) and the workflow functions
  (`EventBrokersWorkflows`, registered in `start`) share: publish and consume through a lease
- **traffic.scala** - `Traffic`: the counters of each connection, route and gateway channel of the node
  (published, failed, consumed, acked, open subscriptions, publish latency), fed by `PluginUtils.publishAll` /
  `subscribe` (`watch`, `publishing`, with a `TrafficScope`: route and channel) and sent to otoroshi's
  metrics; and `TrafficReports`, the windows by route, channel, connection and topic that the extension
  drains every `traffic.report-interval` into `EventBrokerTrafficReport` events. `EventBrokerClient.lag`
  is implemented by kafka and redis streams
- **analytics/** - what the user analytics keep and answer: the projections of the traffic reports and of
  the connection state changes (projections.scala), the `cloudapim_events_*` queries (queries.scala, on
  the sql blocks of sql.scala, every one with `channel`, `topic`, `connection`, `broker`, `type`,
  `content_type`, `access`, `webhook`, `connection_ids`, `route_ids` parameters, values inlined only when
  they match `Literal`; `cloudapim_events_breakdown` and `_series_by` take any of the `Dimensions`) and
  the seeded dashboard (dashboards.scala)
- **replies.scala** - `ReplyListeners`: one reply subscription per connection and destination on each
  node, for the request reply plugin (`plugins/reply.scala`), stopped when idle and limited in number
  (`replies.*` settings)
- **events.scala** - `EventBrokerConnectionEvent` (each state change) and
  `EventBrokerConnectionUnavailableAlert` (one per outage)
- **cloudevents.scala** - `CloudEvent` (structured json, batches, the http binary mode, the legacy
  format) and `CloudEventBindings`: how an event becomes a `BrokerMessage` on each kind (binary mode
  with `ce_` headers on kafka, pulsar and redis streams (fields of the entry), `cloudEvents:` application
  properties on rabbitmq, `cloudEvents_` properties on artemis (jms compatible), user properties on mqtt 5, structured payload on redis pub/sub and mqtt 3.1.1)
  and back, a message without cloudevents attributes being synthesized
  (position as id, `/<kind>/<topic>` as source), broker metadata added as `<kind><name>` extensions
- **api.scala** - `BrokerMessage`, a message as a broker carries it (key, data, headers, metadata:
  routing hints going out, what the broker says coming in), and the `EventBrokerClient` contract:
  - a client must not touch the network in its constructor: `start` / `healthcheck` / `close` run on
    the manager's io pool, bounded by timeouts. `BlockingIo` keeps that pool for the library calls that
    block (Kafka `send`, RabbitMQ publishes)
  - `publish(events, opts)`: one `PublishResult` per event, in order; a refused event is a failed
    result, never a failed future
  - `subscribe(spec)`: a `Future[Source[ReceivedEvent, ?]]` that fails before anything streams when
    the subscription cannot be opened (`IllegalArgumentException` = the call's fault, 400; anything
    else = the broker's, 502). Wrap the source with `Subscribed(source)(release)`: it releases on
    termination, and if the source is never run. `ReceivedEvent.ack()` is called by the plugins as the
    event is handed over (`PluginUtils.handOver`)
  - `capabilities` (acks, groups, replay, keys, headers): `PluginUtils.subscribe` refuses a spec the
    broker cannot serve. Keep them and the readme's table in sync
- **clients/** - one `EventBrokerClient` per broker kind; redis has two, pub/sub (redis.scala) and
  streams (redisstreams.scala), picked by the `mode` of the connection. artemis.scala speaks the core
  protocol (addresses, routing types, queues), not jms; a subscription's session delivers on a thread
  that waits while the subscriber is behind (the consumer window then stops the broker)
- **plugins/** - `HttpEventsIngester`, `HttpEventsConsumer` (http.scala), `SseEventConsumer` (sse.scala),
  `IngesterConsumerWebsocket` (ws.scala), `HttpEventsRequestReply` (reply.scala), `EventsGateway`
  (gateway.scala), `EventBrokersDataExporter` (exporter.scala). They only read their config: what they
  serve is in serving.scala (`Serving.publish`, `consume`, `stream`, `websocket`, `requestReply`), called
  by the single-connection plugins with their config and by the gateway with the one of the channel a call
  names. channels.scala holds the gateway's config (`EventsGatewayConfig`, `GatewayChannel`), the scopes of
  the api keys (`Scopes`, `event_brokers_scopes` metadata), its paths (`GatewayEndpoint`, read from the end
  of the path) and its AsyncAPI document; events.scala reads requests into events (`Ingest`), writes
  them (`Output`, `OutputFormat`: cloudevents or raw) and makes the SSE ids (`SseIds`: kafka offsets,
  redis stream ids, pulsar message ids, rabbitmq stream offsets, for `Last-Event-ID` resume); utils.scala holds the shared plugin config
  (`EventBrokerPluginConfig`: `options` fixed by the route and evaluated with the expression language,
  `allowed_overrides`, `allowed_topics`), `CallOptions` (the policy: a caller option not allowed is a
  400, caller values are never evaluated, per-event routing is checked too), `subscriptionSpec`
  (options to `SubscriptionSpec`), `subscribe`, `handOver` and `publishAll` (batches of 100 / 10 ms), and
  `answering`, which every `callBackend` goes through: what a plugin refuses goes out as a response, its reason in
  `GwErrorKey`, or otoroshi sends no gateway event for the call and it is missing from the analytics.
  serving.scala holds `InFlight`, the client acks of the websocket (`acks=client`, `max_in_flight`).
  Test routes allow every option (`Gateway.everythingAllowed`); `PolicySuite` tests the policy
- **studio/** - Events Studio: `EventsStudio` (studio.scala: the page, its assets, the bootstrap, the
  settings of the danger zone, the console, which calls the `EventsGateway` of a workspace route in process
  for the backoffice user) and `EventsStudioApi` (api.scala, on base.scala: the admin api of the studio,
  `/api/extensions/cloud-apim/extensions/event-brokers/studio`, its only writer; every entity read and
  written with the rights of the caller, through the resource access of the admin api). A workspace is a
  team and a route tagged `events_studio_workspace`; what it owns carries the same metadata; nothing else
  is stored
- **ui/events-studio/** - the front of the studio (React 19, plain css, no ui library, the same base as AI
  Studio), built by vite into `src/main/resources/cloudapim/extensions/event-brokers/studio`, not committed:
  `sbt assembly` refuses to run without it (`mise run studio:build`). `src/core/ops.js` lists the operations
  with the permission each needs; `npm test` checks them against the routes of api.scala. A route added to
  the studio api gets its operation there
- **src/main/resources/cloudapim/extensions/event-brokers/** - backoffice page (plain JS, no build) and icon

Source paths don't always match packages: the extension entry point and the plugins are declared in
`otoroshi_plugins.com.cloud.apim...` packages (Otoroshi's classpath scanning only looks there), the rest
in `com.cloud.apim.otoroshi.extensions.eventbrokers...`.

## Testing

- `src/test/scala/.../eventbrokers/*Suite.scala` - unit suites, no infrastructure.
- `it/ConnectionsApiSuite` covers what the admin api accepts (no docker).
- `it/AdminRightsSuite` covers the rights on the admin routes (`Gateway.createAdminApikey` makes a narrow
  key), `it/ReplyListenersSuite` the reply subscriptions, both without docker.
- `it/ConnectionManagerSuite` drives a `ConnectionManager` of its own over `FakeClient`s (no docker):
  the place for lifecycle rules. `it/ConnectionsSuite` checks the same against a real Redis (paused
  with `docker pause`, connections counted with `INFO clients`).
- `src/test/scala/.../eventbrokers/it/` - integration suites. `Gateway` boots one real Otoroshi in the
  test jvm (in-memory storage, extension enabled) shared by every suite; `Brokers` starts one
  testcontainers container per broker, lazily, shared too. Each suite creates a connection and routes
  through the admin API and calls the routes over HTTP (pekko-http, one TCP connection per call, so
  ending a stream hangs up on the gateway like a real client would). `BrokerSuite` skips the suite
  when no docker daemon is reachable.
- Pub/sub brokers (Redis pub/sub, MQTT, Pulsar from latest) only deliver once the subscription is in
  place and the gateway gives no signal for it: use `keepPublishing` + `assertConsecutive` rather than
  sleeps. Where the broker keeps what it got (Kafka, Redis streams), publish first and read `from=earliest`.
- **Tests named `.fail` pin a known defect**: they pass while it is there and fail once it is fixed.
  When you fix one, remove the marker (and its comment). Check a `.fail` test fails for the reason its
  comment gives, not because of the harness.
- `it/TlsSuite` runs every broker with mutual tls (`TlsBrokers`), with a ca and certificates made by `Pki`
  and created in the store through the admin api. `it/AuthSuite` does the same for authentication
  (`AuthBrokers`: kafka scram and plain, pulsar jwt tokens, redis acl, mosquitto password file).
- `build.sbt` needs `Test / classLoaderLayeringStrategy := Flat` (classpath scanning) and the netty /
  play-json `dependencyOverrides` (Otoroshi's own overrides don't travel through its pom). Logs go
  through `src/test/resources/logback-test.xml`, forced with `logger.resource` because Play otherwise
  loads the `logback.xml` of the Otoroshi jar.

## Documentation

`documentation/` is the Docusaurus site (published to GitHub Pages by `.github/workflows/documentation.yaml`
on each change under it). Pages are plain markdown (`.md`, read as CommonMark: `<id>` and `{...}` stay
text); a description with a `: ` in its front matter must be quoted. A feature, an option or a setting
that changes goes in its page too; `npm run build` in `documentation/` fails on a broken link.

## Roadmap

`ROADMAP.md` holds the plan (phases, tasks, decisions taken) and what is done: tick its boxes, with the
link of the pull request, in the pull request that does the work.

## CI and releases

- `.github/workflows/ci.yaml` runs `sbt test` on every push to main and every pull request (docker is
  available on the runners).
- `.github/workflows/release.yaml` is started by hand with a version: tests, assembly, tag, GitHub
  release with the jar and its sha-256.
