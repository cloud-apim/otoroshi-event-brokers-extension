---
title: Events
description: The Otoroshi events and alerts of the extension.
---

# Events

## EventBrokerConnectionEvent

Sent each time a connection changes state on a node.

```json
{
  "@id": "...", "@timestamp": 1792663171364, "@type": "EventBrokerConnectionEvent",
  "@product": "otoroshi", "@serviceId": "connection_...", "@service": "orders", "@env": "prod",
  "connection": { "id": "connection_...", "name": "orders", "broker": "kafka", "_loc": { "tenant": "default", "teams": ["default"] } },
  "node": { "id": "...", "name": "standalone", "mode": "Off" },
  "previous_state": "connecting",
  "state": "connected",
  "status": { "state": "connected", "since": 1792663171364, "error": null, "failures": 0 }
}
```

## EventBrokerTrafficReport

Sent by each node every `traffic.report-interval` (30 seconds), for every route, channel, api key,
connection, topic, type, content type, access and webhook that moved during the window, or has a
subscription open at its end. The api key is the one of the caller (none on a route without keys). The
route and the channel are those of the plugin or the [events gateway](../routes/events-gateway.md) that
served the traffic, or of the workspace of a webhook made in [Events Studio](../features/events-studio.md);
none for the other webhooks, the exporter, the workflow functions and the admin API. The topic is what the
call named (topic, queue, stream, address, routing key), none for the default of the connection.

`type` and `content_type` are the type of the cloudevents and the media type of their data (no
parameters), none for a subscription that did not deliver. Past 50 topics, or types, or content types, for
a route, channel and connection in a window, the others count as `*`. `access` is how the events got in or
out: `http` (a `POST`), `ndjson` (a `GET` reading json lines), `sse`, `websocket`, `request` (request reply),
`webhook`, `exporter`, `workflow` or `admin` (the tryout routes of the admin API). `webhook` and
`deliveries` are there for the events a webhook read: what it delivered, retried, gave up on and
dead-lettered.

```json
{
  "@id": "...", "@timestamp": 1792663171364, "@type": "EventBrokerTrafficReport",
  "@product": "otoroshi", "@serviceId": "route_...", "@service": "Shop events", "@env": "prod",
  "node": { "id": "...", "name": "standalone", "mode": "Off" },
  "window": { "from": 1792663141364, "to": 1792663171364, "duration_ms": 30000 },
  "route": { "id": "route_...", "name": "Shop events", "_loc": { "tenant": "default", "teams": ["default"] }, "groups": ["default"] },
  "connection": { "id": "connection_...", "name": "orders", "broker": "kafka", "_loc": { "tenant": "default", "teams": ["default"] } },
  "channel": "orders",
  "topic": "orders.v1",
  "apikey": { "clientId": "h1krf8sbqo955gww", "clientName": "billing service" },
  "type": "com.shop.order.created", "content_type": "application/json", "access": "sse",
  "published": 120, "publish_failed": 0, "consumed": 118, "acked": 118,
  "bytes_in": 48211, "bytes_out": 47402,
  "publish": { "batches": 31, "ms_sum": 140, "ms_max": 22 },
  "subscriptions": { "opened": 1, "open": 2 },
  "deliveries": { "delivered": 0, "retried": 0, "failed": 0, "dead_lettered": 0 }
}
```

`subscriptions.open` is what is open at the end of the window; everything else is what happened during it.

## EventBrokerConnectionUnavailableAlert

An `AlertEvent`, `alert: EventBrokerConnectionUnavailable`: a connection could not connect, or lost
its broker. One per outage.

```json
{
  "@type": "AlertEvent", "alert": "EventBrokerConnectionUnavailable",
  "connection": { "id": "connection_...", "name": "orders", "broker": "kafka" },
  "previous_state": "connected",
  "error": "TimeoutException: ...",
  "status": { "state": "unavailable", "failures": 2 }
}
```

`previous_state` says which: `connecting` (it never worked with these settings) or `connected` (it
lost its broker).

## EventBrokerWebhookDeliveryFailedAlert

An `AlertEvent`, `alert: EventBrokerWebhookDeliveryFailed`: a webhook gave an event up (refused by its
endpoint, or every attempt failed), and no dead letters took it.

```json
{
  "@type": "AlertEvent", "alert": "EventBrokerWebhookDeliveryFailed",
  "webhook": { "id": "webhook_...", "name": "orders to billing", "connection": "connection_...", "url": "https://billing.internal/events" },
  "event": { "id": "...", "source": "/shop", "type": "com.acme.order.created" },
  "attempts": 5,
  "reason": "the endpoint answered 503"
}
```
