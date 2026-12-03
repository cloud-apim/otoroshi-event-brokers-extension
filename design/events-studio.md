# Events Studio

Decided on 2026-12-02 (see the decisions at the end of this page). The plan, step by step, is phase 6 of
`ROADMAP.md`.

## What it is

One console on top of the extension, organised by **workspace**. A workspace is an event API: one
endpoint (a preconfigured route), the brokers behind it, named **channels**, the keys that call it, the
webhooks it pushes to; with a console to try it and dashboards of what goes through it. It is to the
event brokers what AI Studio is to the LLM extension: you get a working endpoint in a minute, without
writing a route by hand.

It is served by the extension at `/extensions/cloud-apim/events-studio` (backoffice session required),
with a "Back to Otoroshi" button, and built the way AI Studio, MCP Studio and Threat Studio are: React 19,
plain css (light and dark themes), no ui library, no router library, hand drawn svg charts, a vite build
written in the extension resources (`src/main/resources/cloudapim/extensions/event-brokers/studio`, not
committed).

**It stores nothing of its own.** A workspace *is* a team and a route tagged with metadata; everything
else is an ordinary entity of Otoroshi or of the extension, tagged
`metadata.events_studio_workspace = <id>` and found back by that tag. The history of the dashboards comes
from the Otoroshi user analytics. The only settings are in the danger zone (see below), like AI Studio's.

## Workspace mapping

| Studio concept | Otoroshi |
|---|---|
| workspace | a team `team_events_studio_<id>` (owner of every entity of the workspace) + a route `route_events_studio_<id>` tagged `events_studio_workspace = <id>`, `events_studio_kind = workspace` |
| its endpoint | the route frontend: `<slug>.<domain>` (subdomain exposure) or `<domain>/<slug>` (path exposure) |
| its route | `IpAddressAllowedList` / `IpAddressBlockList` (enabled when they have addresses), `MandatoryConsumerPreset` (api keys tagged `events_studio_ws_<id>`), `Cors` (disabled until origins are set: a browser `EventSource` needs it), `EventsGateway` (the channels) |
| brokers | `EventBrokerConnection`s tagged with the workspace and located in its team (**owned**), or connections of the gateway the workspace only names (**shared**: listed read only, never edited nor deleted by the studio) |
| channels | the `channels` of the `EventsGateway` config on the route: a public name → a connection, what it reads or writes there (topic, queue, stream, routing key, ...), the operations it allows, the options policy |
| api keys | api keys authorized on the route, tagged `events_studio_ws_<id>`; `metadata.event_brokers_scopes` narrows a key to channels and operations (`orders:publish payments:consume`, absent: everything); quotas and expiration as in AI Studio |
| webhooks | `EventBrokerWebhook`s tagged with the workspace, reading the connection and the topic of a channel |
| dashboards | the user analytics: the core gateway queries narrowed to the route, and the `cloudapim_events_*` queries of the extension narrowed with `route_ids` |
| console | backoffice routes that call the `EventsGateway` of the workspace route in process for the backoffice user (as the AI Studio chat calls its `OpenAiCompatApi`): no api key, the same policy as any caller |
| settings | `globalConfig.extensions.cloud-apim_extensions_eventbrokers.eventsstudio`: `enabled`, `domain`, `exposure`, `public_scheme`, `public_port`, default quotas |
| theme | the `events_studio_theme` preference of the backoffice user (`light`, `dark` or `system`) |

A workspace is deleted route first (nothing is served while the rest goes), then what it owns (keys,
webhooks, connections), then its team. A shared connection is never deleted. Two workspaces never share
a slug, and a slug is also refused when any route of the gateway already answers on the domain it would
take (AI Studio uses the same default domain).

Workspaces can be created in another organization (tenant) the caller can write, as in AI Studio.

## The gateway plugin: `EventsGateway`

The existing plugins serve one connection, in one direction, on a whole route. A workspace has many
channels, each with several operations: one plugin instance per channel and per direction, told apart by
path `include`s, would be fragile and unreadable. `EventsGateway` is one backend plugin that dispatches on
the path, built from what the other plugins already use (`Ingest`, `Output`, `SseIds`, `InFlight`,
`ReplyListeners`, `CallOptions`, `PluginUtils.publishAll` / `subscribe`). It is a plugin like the others:
documented with them, usable on any route, without the studio.

| Endpoint | Does |
|---|---|
| `GET /channels` | the channels the caller may use, with their operations |
| `POST /channels/:name/events` | publish: a cloudevent, a batch, ndjson, or raw data (what the ingester reads) |
| `GET /channels/:name/events` | consume: ndjson, or server-sent events with `Accept: text/event-stream` (`Last-Event-ID` resume where the broker allows it) |
| `GET /channels/:name/ws` | websocket, in and / or out (`acks=client`, `max_in_flight`) |
| `POST /channels/:name/request` | request reply |
| `GET /asyncapi.json` | an AsyncAPI 3.0 document of the channels the caller may use |

```json
{
  "channels": [
    {
      "name": "orders",
      "description": "Orders, as they are placed",
      "enabled": true,
      "operations": ["publish", "consume", "stream", "websocket"],
      "ref": "event-broker-connection_xxx",
      "options": { "topic": "orders.v1", "group": "${apikey.clientId}", "delivery": "at-least-once" },
      "allowed_overrides": ["take", "drop", "duration", "format", "heartbeat"],
      "allowed_topics": []
    }
  ]
}
```

A channel is an `EventBrokerPluginConfig` (`ref`, `options`, `allowed_overrides`, `allowed_topics`)
with a name, a description and its operations: the options policy is the one of the other plugins.
Unknown channel: 404. Operation the channel does not allow: 405. Scope the key does not have: 403. The
policy and the broker errors are the existing ones (400, 502, 503).

A spike comes first: whether one class can be both `NgBackendCall` and `NgWebsocketBackendPlugin` on a
route (the engine should only look at websocket backend plugins for upgrade requests); otherwise the
workspace route carries a second instance, for websockets, with an `include` on `/channels/[^/]+/ws`.

## Dashboards

Today the traffic is counted in memory, per node, by connection and by route (`Traffic`: status api,
otoroshi metrics): no history, no channel, no topic. What the route serves over http already lands in the
user analytics (the core gateway events table): requests, statuses, latency, api keys, for free once
narrowed to the route.

What is added:

- `Traffic` also counts by route, channel, connection and topic (topics per report capped, the rest
  counted under one `*` row: a caller naming topics must not grow the table without bound)
- `EventBrokerTrafficReport`, an analytic event sent by each node every `traffic-report-interval`
  (default 30 s), with the deltas of every key that moved: published, publish failed, consumed, acked,
  bytes in and out, publish latency (sum, count, max), open subscriptions, subscriptions opened
- the projection `cloud-apim.event-brokers-traffic`: one row per key and report, the common column
  contract of the projections plus channel, connection, broker, topic, node and the counters
- the queries `cloudapim_events_*`, every one with `route_ids`, `channel` and `connection` parameters:
  totals, over time, by channel / topic / connection, failure rate, publish latency, open subscribers over
  time, consumed against published; and the recent calls and errors of a route from the gateway table
- a seeded user dashboard, "Event Brokers - Overview", so the backoffice gets them too
- connection outages: the core alerts table only keeps the alerts of the analytics rules, so the changes of
  state of the connections (`EventBrokerConnectionEvent`) get a projection of their own,
  `cloud-apim.event-brokers-connections`

Without the user analytics exporter, the pages show the live counters of the node (status api) and say
that history needs it. Consumer lag stays live (`_lag`: Kafka and Redis streams).

## Pages

- **Workspaces**: list, create (name, slug, organization)
- **Overview**: the endpoint, a quickstart (create a key, publish, tail with curl, `EventSource` and a
  websocket), the health of the brokers, the numbers of the last 24 hours
- **Brokers**: owned and shared connections, a form per broker (`src/lib/schemas.js`, always seeded from
  `_template?broker=`, **Full form** goes to the backoffice), status, publish and peek, lag
- **Channels**: list and editor (connection, target named the way the broker names it, operations,
  delivery and group, options policy, format), with their traffic
- **Console**: compose a CloudEvent (type, source, subject, data, extensions, key, headers), publish it,
  tail the channel live next to it (server-sent events), peek without acking, request reply
- **Keys**: create, reset the secret, disable, delete; scopes per channel and operation, quotas, expiration
- **Webhooks**: from a channel to a url (structured, binary or raw, signed), retries, dead letters, what each
  node delivers
- **Activity**: the dashboards (throughput, failures, latency, subscribers, statuses, top keys), over a period
- **Logs**: the recent calls of the endpoint and its errors
- **API**: the endpoints with snippets (curl, JavaScript, Python), the AsyncAPI document
- **Settings**: name, slug, description, enabled, ip lists, timeouts, cors origins, delete

## Code

- `ui/events-studio/`: the front (`npm run dev` against a local otoroshi on `.oto.tools`, `npm run build`)
- `studio/studio.scala`: the html page, the assets, the bootstrap, the console routes (backoffice routes)
- `studio/api.scala`: the studio admin api, `/api/extensions/cloud-apim/extensions/event-brokers/studio`,
  scoped by workspace: every entity read or written with the rights of the caller, an audit event for
  every write. It is the only writer: the front never builds an entity itself
- `ui/events-studio/src/core/ops.js`: the operations, each with the permission it needs and its route of
  the studio admin api, checked against the scala routes by `npm test`. It is what lets an enterprise
  edition (members, roles, audit) serve the same front later, the way AI Studio Enterprise and Threat
  Studio Enterprise do; nothing of that edition is built here
- `plugins/gateway.scala`: `EventsGateway`
- `analytics/`: the projection, the queries, the dashboard
- `mise.toml` (as in the sibling extensions): `studio:dev`, `studio:build`, `studio:test`, `assembly` (builds
  the front first), `rebuild`. `sbt assembly` refuses to build a jar without the studio; CI and the release
  workflow build the front before the tests
- a setting added to a broker also goes in `schemas.js` (to add to the list in `CLAUDE.md`)

Tests: `it/EventsGatewaySuite` (every broker, scopes, errors), `it/StudioApiSuite` (the entities a
workspace produces, the rights, the deletion), a traffic report suite and the queries against a postgres
container (the user analytics need one), the unit tests of the front.

## Decisions

Taken on 2026-12-02 (also in the decisions of `ROADMAP.md`):

1. **The gateway**: a new plugin, `EventsGateway`, rather than workspace routes composed of the existing
   plugins (one instance per channel and direction).
2. **Shared brokers**: a workspace may name a connection it does not own, read only, besides the ones it
   creates.
