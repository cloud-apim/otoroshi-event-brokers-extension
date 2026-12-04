---
title: Observability
description: Events, alerts, traffic counters, the lag of the groups, and metrics.
---

# Observability

## Events and alerts

| Event | `@type` / `alert` | Sent when |
|---|---|---|
| `EventBrokerConnectionEvent` | `EventBrokerConnectionEvent` | a connection changes state on a node |
| `EventBrokerTrafficReport` | `EventBrokerTrafficReport` | every `traffic.report-interval`, what moved on a node (see below) |
| `EventBrokerConnectionUnavailableAlert` | `AlertEvent` / `EventBrokerConnectionUnavailable` | a connection cannot connect, or loses its broker |
| `EventBrokerWebhookDeliveryFailedAlert` | `AlertEvent` / `EventBrokerWebhookDeliveryFailed` | a webhook gives an event up, and no dead letters took it |

They go through Otoroshi's data exporters, like every other event (to a broker too, with the
[exporter](../features/data-exporter.md)). Their content is in the [reference](../reference/events.md).
One unavailability alert per outage, not one per attempt.

## Traffic

Every node counts what goes through its connections and its routes since it started: in the status
of each connection, in the backoffice list, and in the admin API.

```bash
curl http://otoroshi-api.oto.tools:8080/api/extensions/cloud-apim/event-brokers/_traffic -u ...
```

```json
{
  "connections": { "connection_...": { "published": 1204, "publish_failed": 2, "consumed": 980, "acked": 980, "subscriptions": 3, "publish_ms": { "mean": 4.2, "max": 87 } } },
  "routes": { "route_...": { "published": 1204, "publish_failed": 2, "consumed": 0, "acked": 0, "subscriptions": 0, "publish_ms": { "mean": 4.2, "max": 87 } } }
}
```

`subscriptions` are the ones open now; `publish_ms` is how long the broker took to take a batch of
events. Webhooks, the exporter, the workflow functions and request reply count on their connection.
`channels` holds the channels of the [events gateways](../routes/events-gateway.md), as
`<route id>/<channel>`.

## History and dashboards

Every `traffic.report-interval` (30 seconds), each node sends an `EventBrokerTrafficReport` for every
route, channel, api key, connection, topic, type and content type of event, access (http, json lines,
server-sent events, websocket, ...) and webhook that moved: what was published, refused, consumed and
acked, the bytes, how long the broker took, the subscriptions opened and open, what the webhooks delivered
([reference](../reference/events.md#eventbrokertrafficreport)).

With Otoroshi's user analytics (an analytics exporter to PostgreSQL), the extension keeps them, and
the changes of state of the connections, in two tables of its own:

| Projection | Table | Keeps |
|---|---|---|
| `cloud-apim.event-brokers-traffic` | `<prefix>_cloudapim_event_brokers_traffic` | the traffic reports, one row each |
| `cloud-apim.event-brokers-connections` | `<prefix>_cloudapim_event_brokers_connections` | the changes of state of the connections, one row each |

Its queries (`cloudapim_events_*`) show up in the widget wizard of the dashboards and can be alerted on.
The api key of the callers is the `apikey_id` of the rows: the api key filter of the dashboards narrows
the traffic to one consumer.
They take the filters of every query (period, route, tenant, ...) and parameters of their own:
`channel`, `topic`, `connection`, `broker`, `type`, `content_type`, `access`, `webhook`, `connection_ids`
and `route_ids` (the calls: `channel`, `channels`, a comma separated list, and `route_ids`).

| Queries | |
|---|---|
| `cloudapim_events_published_total`, `_consumed_total`, `_acked_total`, `_publish_failed_total`, `_bytes_in_total`, `_bytes_out_total`, `_subscriptions_opened_total` | sums over the period |
| `cloudapim_events_publish_failure_rate`, `_publish_latency_avg`, `_publish_latency_max`, `_channels_active` | ratios and figures |
| `cloudapim_events_traffic_over_time`, `_published_over_time`, `_consumed_over_time`, `_failures_over_time`, `_bytes_over_time`, `_publish_latency_over_time` | over time |
| `cloudapim_events_subscribers_over_time` | the subscriptions open, over time |
| `cloudapim_events_by_channel_over_time`, `_by_topic_over_time` | the busiest channels and topics, over time |
| `cloudapim_events_top_channels`, `_top_topics`, `_top_routes`, `_top_apikeys`, `_by_connection`, `_by_broker`, `_by_node`, `_channels_table`, `_topics_table` | rankings |
| `cloudapim_events_connection_outages_total`, `_connection_outages_over_time`, `_outages_by_connection`, `_connection_changes` | the outages of the connections |
| `cloudapim_events_breakdown` (`by`) | one row per value of a dimension, with every figure: `channel`, `topic`, `apikey`, `connection`, `broker`, `type`, `content_type`, `access`, `webhook`, `node`, `route` |
| `cloudapim_events_series_by` (`by`, `measure`) | a measure over time, one series per value of a dimension: `moved` (published and consumed), `published`, `consumed`, `refused`, `acked`, `bytes`, `delivered`, `delivery_failed` |
| `cloudapim_events_webhook_delivered_total`, `_webhook_failed_total`, `_webhook_deliveries_over_time` | the deliveries of the webhooks |
| `cloudapim_events_recent_calls`, `_calls_total`, `_calls_errors_total`, `_calls_over_time`, `_calls_duration_over_time`, `_calls_by_status`, `_calls_by_apikey`, `_calls_by_channel`, `_calls_errors_by_channel` | the calls of the events gateways, from the gateway events; `_recent_calls` says why a call was refused (`error`) |

What a plugin of the extension refuses (a 400, a 403, a 404, a broker that is down) is answered as the response of
the call, its reason in the `gwError` of its gateway event (`err` set): Otoroshi sends no gateway event for the error
of a plugin, and the call would be missing from the analytics. The caller gets the same status, headers and body.
A websocket refused before it is opened has no gateway event.

Once an analytics exporter is active, the **Event Brokers - Overview** dashboard is installed: an
ordinary user dashboard, free to change (a version nobody changed follows the newer versions of the
extension).

## How far behind a group is

Where the broker tells it: Kafka, from the committed offsets of the group against the end of each
partition; Redis streams, from `XINFO GROUPS` (its `lag`, what is pending, the last entry delivered).
Elsewhere, a `501`.

```bash
curl 'http://otoroshi-api.oto.tools:8080/api/extensions/cloud-apim/event-brokers/connections/<id>/_lag?group=billing&topic=orders' -u ...
```

```json
{ "group": "billing", "lag": 3, "partitions": [{ "topic": "orders", "partition": 0, "committed": 2, "end": 5, "lag": 3 }] }
```

A webhook reads in the group `otoroshi-webhook-<id>`: its lag says how far behind its deliveries are.

## Metrics

When Otoroshi's metrics are enabled (its Prometheus export included):

| Metric | |
|---|---|
| `cloud-apim.event-brokers.connections.<state>` | how many connections of the node are in each state |
| `cloud-apim.event-brokers.connections.transitions.<state>` | how many times a connection went into a state |
| `cloud-apim.event-brokers.connections.<id>.published`, `.publish_failed`, `.consumed`, `.acked` | the traffic of a connection |
| `cloud-apim.event-brokers.connections.<id>.publish` (timer), `.subscriptions` (gauge) | how long publishing takes, what is open |
| `cloud-apim.event-brokers.routes.<id>.*` | the same, for a route |
| `cloud-apim.event-brokers.routes.<id>.channels.<channel>.*` | the same, for a channel of an events gateway |
| `cloud-apim.event-brokers.webhooks.<id>.delivered`, `.retried`, `.failed`, `.dead_lettered` | the deliveries of a webhook |
