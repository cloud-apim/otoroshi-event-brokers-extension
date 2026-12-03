package com.cloud.apim.otoroshi.extensions.eventbrokers

import com.cloud.apim.otoroshi.extensions.eventbrokers.entities.{EventBrokerConnection, EventBrokerWebhook}
import org.joda.time.DateTime
import otoroshi.env.Env
import otoroshi.events.{AlertEvent, AnalyticEvent}
import otoroshi.next.models.NgRoute
import play.api.libs.json.*

private def connectionJson(connection: EventBrokerConnection): JsObject = Json.obj(
  "id"     -> connection.id,
  "name"   -> connection.name,
  "broker" -> connection.kind.name,
  "_loc"   -> connection.location.json
)

/** the node an event comes from: every node has its own clients and its own traffic */
private def nodeJson(env: Env): JsObject = Json.obj("id" -> env.clusterConfig.id, "name" -> env.clusterConfig.name, "mode" -> env.clusterConfig.mode.name)

/**
 * Sent each time a connection changes state on a node (connected, unavailable, closed), so data
 * exporters can follow the brokers. Every node sends its own: each one has its own clients.
 */
final case class EventBrokerConnectionEvent(
    connection: EventBrokerConnection,
    previous: ConnectionStatus,
    current: ConnectionStatus,
    env: Env
) extends AnalyticEvent {

  val `@id`: String                          = env.snowflakeGenerator.nextIdStr()
  val `@timestamp`: DateTime                 = DateTime.now()
  override def `@type`: String               = "EventBrokerConnectionEvent"
  override def `@service`: String            = connection.name
  override def `@serviceId`: String          = connection.id
  override def fromOrigin: Option[String]    = None
  override def fromUserAgent: Option[String] = None

  override def toJson(using _env: Env): JsValue = Json.obj(
    "@id"            -> `@id`,
    "@timestamp"     -> play.api.libs.json.JodaWrites.JodaDateTimeNumberWrites.writes(`@timestamp`),
    "@type"          -> `@type`,
    "@product"       -> _env.eventsName,
    "@serviceId"     -> `@serviceId`,
    "@service"       -> `@service`,
    "@env"           -> _env.env,
    "connection"     -> connectionJson(connection),
    "node"           -> nodeJson(_env),
    "previous_state" -> previous.state.name,
    "state"          -> current.state.name,
    "status"         -> current.json
  )
}

/** Sent when a connection becomes unavailable on a node: it could not connect, or lost its broker. */
final case class EventBrokerConnectionUnavailableAlert(
    connection: EventBrokerConnection,
    previous: ConnectionStatus,
    current: ConnectionStatus,
    env: Env
) extends AlertEvent {

  val `@id`: String                          = env.snowflakeGenerator.nextIdStr()
  val `@timestamp`: DateTime                 = DateTime.now()
  override def `@service`: String            = connection.name
  override def `@serviceId`: String          = connection.id
  override def fromOrigin: Option[String]    = None
  override def fromUserAgent: Option[String] = None

  override def toJson(using _env: Env): JsValue = Json.obj(
    "@id"            -> `@id`,
    "@timestamp"     -> play.api.libs.json.JodaWrites.JodaDateTimeNumberWrites.writes(`@timestamp`),
    "@type"          -> `@type`,
    "@product"       -> _env.eventsName,
    "@serviceId"     -> `@serviceId`,
    "@service"       -> `@service`,
    "@env"           -> _env.env,
    "alert"          -> "EventBrokerConnectionUnavailable",
    "connection"     -> connectionJson(connection),
    // connecting: it never worked with these settings. connected: it lost its broker
    "previous_state" -> previous.state.name,
    "error"          -> current.error,
    "status"         -> current.json
  )
}

/** Sent when a webhook gives an event up: refused by its endpoint, or failed every attempt, and no dead letters took it. */
final case class EventBrokerWebhookDeliveryFailedAlert(webhook: EventBrokerWebhook, event: CloudEvent, attempts: Int, reason: String, env: Env) extends AlertEvent {

  val `@id`: String                          = env.snowflakeGenerator.nextIdStr()
  val `@timestamp`: DateTime                 = DateTime.now()
  override def `@service`: String            = webhook.name
  override def `@serviceId`: String          = webhook.id
  override def fromOrigin: Option[String]    = None
  override def fromUserAgent: Option[String] = None

  override def toJson(using _env: Env): JsValue = Json.obj(
    "@id"        -> `@id`,
    "@timestamp" -> play.api.libs.json.JodaWrites.JodaDateTimeNumberWrites.writes(`@timestamp`),
    "@type"      -> `@type`,
    "@product"   -> _env.eventsName,
    "@serviceId" -> `@serviceId`,
    "@service"   -> `@service`,
    "@env"       -> _env.env,
    "alert"      -> "EventBrokerWebhookDeliveryFailed",
    "webhook"    -> Json.obj("id" -> webhook.id, "name" -> webhook.name, "connection" -> webhook.connection, "url" -> webhook.endpoint.url),
    "event"      -> Json.obj("id" -> event.id, "source" -> event.source, "type" -> event.`type`),
    "attempts"   -> attempts,
    "reason"     -> reason
  )
}

/**
 * What went through a node for one key (a route, a channel of an events gateway, an api key, a connection, a topic)
 * during a window: sent by each node every `traffic.report-interval`, for every key that moved or has a
 * subscription open. The analytics keep them (see `analytics/projections.scala`).
 */
final case class EventBrokerTrafficReport(
    key: TrafficKey,
    delta: TrafficDelta,
    route: Option[NgRoute],
    connection: Option[EventBrokerConnection],
    apikey: Option[otoroshi.models.ApiKey],
    webhook: Option[EventBrokerWebhook],
    from: Long,
    to: Long,
    env: Env
) extends AnalyticEvent {

  val `@id`: String                          = env.snowflakeGenerator.nextIdStr()
  val `@timestamp`: DateTime                 = new DateTime(to)
  override def `@type`: String               = "EventBrokerTrafficReport"
  override def `@service`: String            = route.map(_.name).orElse(connection.map(_.name)).getOrElse(key.connection)
  override def `@serviceId`: String          = key.route.getOrElse(key.connection)
  override def fromOrigin: Option[String]    = None
  override def fromUserAgent: Option[String] = None

  override def toJson(using _env: Env): JsValue = Json.obj(
    "@id"           -> `@id`,
    "@timestamp"    -> play.api.libs.json.JodaWrites.JodaDateTimeNumberWrites.writes(`@timestamp`),
    "@type"         -> `@type`,
    "@product"      -> _env.eventsName,
    "@serviceId"    -> `@serviceId`,
    "@service"      -> `@service`,
    "@env"          -> _env.env,
    "node"          -> nodeJson(_env),
    "window"        -> Json.obj("from" -> from, "to" -> to, "duration_ms" -> (to - from)),
    "route"         -> key.route.map { id =>
      Json.obj("id" -> id) ++ route.map(r => Json.obj("name" -> r.name, "_loc" -> r.location.json, "groups" -> r.groups)).getOrElse(Json.obj())
    },
    "connection"    -> connection.map(connectionJson).getOrElse(Json.obj("id" -> key.connection)),
    "channel"       -> key.channel,
    "topic"         -> key.topic,
    // the type and the content type of the events (none for the subscriptions themselves)
    "type"          -> key.eventType,
    "content_type"  -> key.contentType,
    // how the events were published or read: http, ndjson, sse, websocket, request, webhook, exporter, workflow, admin
    "access"        -> key.access,
    "webhook"       -> key.webhook.map(id => Json.obj("id" -> id) ++ webhook.map(w => Json.obj("name" -> w.name)).getOrElse(Json.obj())),
    // the api key of the callers: the consumers of an event api
    "apikey"        -> key.apikey.map(id => Json.obj("clientId" -> id) ++ apikey.map(k => Json.obj("clientName" -> k.clientName)).getOrElse(Json.obj())),
    "published"     -> delta.published,
    "publish_failed" -> delta.publishFailed,
    "consumed"      -> delta.consumed,
    "acked"         -> delta.acked,
    "bytes_in"      -> delta.bytesIn,
    "bytes_out"     -> delta.bytesOut,
    "publish"       -> Json.obj("batches" -> delta.publishBatches, "ms_sum" -> delta.publishMillis, "ms_max" -> delta.publishSlowest),
    "subscriptions" -> Json.obj("opened" -> delta.subscriptionsOpened, "open" -> delta.subscriptionsOpen),
    "deliveries"    -> Json.obj("delivered" -> delta.delivered, "retried" -> delta.deliveryRetried, "failed" -> delta.deliveryFailed, "dead_lettered" -> delta.deadLettered)
  )
}
