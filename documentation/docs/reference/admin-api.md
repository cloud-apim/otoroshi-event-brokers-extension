---
title: Admin API
description: The entities of the extension and its admin routes.
---

# Admin API

Every call takes the credentials of the admin API (`-u admin-api-apikey-id:admin-api-apikey-secret`
on a fresh Otoroshi), on its host (`otoroshi-api.oto.tools`).

## Entities

| Entity | Path |
|---|---|
| Connections | `/apis/event-brokers.extensions.cloud-apim.com/v1/event-broker-connections` |
| Webhooks | `/apis/event-brokers.extensions.cloud-apim.com/v1/event-broker-webhooks` |

The usual routes of Otoroshi's entities: `GET` (all), `GET /<id>`, `POST`, `PUT /<id>`, `PATCH /<id>`,
`DELETE /<id>`, `_template` (`_template?broker=<broker>` for a connection), bulk routes. A write whose
settings are not valid is a `400` listing every field at fault.

## Routes

| Method | Path | |
|---|---|---|
| `GET` | `/api/extensions/cloud-apim/event-brokers/connections/_status` | the status of every connection on this node, with its traffic |
| `GET` | `/api/extensions/cloud-apim/event-brokers/connections/<id>/_status` | the status of a connection |
| `POST` | `/api/extensions/cloud-apim/event-brokers/connections/<id>/_publish` | publishes the body ([Try a connection](../features/try-a-connection.md)) |
| `GET` | `/api/extensions/cloud-apim/event-brokers/connections/<id>/_peek` | reads a few events without acking them |
| `GET` | `/api/extensions/cloud-apim/event-brokers/connections/<id>/_lag?group=<group>&topic=<topic>` | how far behind a group is ([Observability](../operations/observability.md)) |
| `GET` | `/api/extensions/cloud-apim/event-brokers/_traffic` | the traffic of the connections and the routes of this node |
| `GET` | `/api/extensions/cloud-apim/event-brokers/webhooks/_status` | the webhooks of this node, and who delivers them |
| `GET` | `/api/extensions/cloud-apim/event-brokers/webhooks/<id>/_status` | a webhook |

They answer for the node serving them: every node has its own clients. They follow the rights of the
caller (an admin api key with `otoroshi-access-rights` metadata, or the user of the backoffice): the
lists and the traffic hold what it may read, anything else is a `404`, and `_publish` needs the right to
write the connection (`403`).

## Events Studio

The admin API of [Events Studio](../features/events-studio.md), under
`/api/extensions/cloud-apim/extensions/event-brokers/studio`. Every entity is read and written with the
rights of the caller (an admin api key with `otoroshi-access-rights` metadata, or the user of the
backoffice), every write is audited.

| Method | Path | |
|---|---|---|
| `GET` | `/_info` | the version of the api, what it offers, the settings of the studio |
| `GET`, `POST` | `/workspaces` | the workspaces the caller may read; a new one (`name`, `description`, `slug`, `organization`) |
| `GET` | `/organizations` | the organizations the caller may create a workspace in |
| `GET`, `PATCH`, `DELETE` | `/workspaces/<id>` | a workspace; its settings (`name`, `description`, `slug`, `enabled`, `keys_required`, `cors_origin`, `allowed_ip_addresses`, `blocked_ip_addresses`); deleting it and what it owns |
| `GET`, `POST` | `/workspaces/<id>/connections` | its brokers (owned and shared); a new one (`name`, `description`, `broker`, `settings`) |
| `GET` | `/workspaces/<id>/connections/_available` | the connections a channel may name |
| `GET` | `/workspaces/<id>/connections/_template?broker=<broker>` | the settings a new connection starts from |
| `GET`, `PUT`, `DELETE` | `/workspaces/<id>/connections/<cid>` | a broker (only the owned ones change) |
| `GET` | `/workspaces/<id>/connections/<cid>/_lag?group=<group>&topic=<topic>` | how far behind a group is |
| `GET`, `POST` | `/workspaces/<id>/channels` | its channels; a new one (`name`, `description`, `enabled`, `connection`, `operations`, `options`, `allowed_overrides`, `allowed_topics`) |
| `GET`, `PUT`, `DELETE` | `/workspaces/<id>/channels/<name>` | a channel |
| `GET` | `/workspaces/<id>/channels/<name>/_peek?take=&within=&from=` | what a channel holds, nothing acked |
| `GET`, `POST` | `/workspaces/<id>/apikeys` | its keys, without their bearer; a new one (`name`, `description`, `enabled`, `scopes`, `valid_until`, `quotas`), answered with its bearer |
| `GET`, `PUT`, `DELETE` | `/workspaces/<id>/apikeys/<client id>` | a key, without its bearer |
| `GET` | `/workspaces/<id>/apikeys/<client id>/_reveal` | the key with its bearer, for who may change the workspace (audited) |
| `POST` | `/workspaces/<id>/apikeys/<client id>/_reset-secret` | a new secret, and the key with its new bearer |
| `GET`, `POST` | `/workspaces/<id>/webhooks` | its webhooks; a new one (`name`, `channel`, `endpoint`, `retry`, `max_in_flight`, `dead_letter`) |
| `GET`, `PUT`, `DELETE` | `/workspaces/<id>/webhooks/<wid>` | a webhook |
| `GET` | `/workspaces/<id>/webhooks/<wid>/_status` | its deliveries on this node |
| `POST` | `/workspaces/<id>/analytics/_query` | a query of the extension (`cloudapim_events_*`) or of the gateway traffic, narrowed to the workspace |
| `GET` | `/workspaces/<id>/live` | the traffic of the workspace on this node, the state of its brokers |
| `GET` | `/workspaces/<id>/asyncapi` | the AsyncAPI document of every channel |
