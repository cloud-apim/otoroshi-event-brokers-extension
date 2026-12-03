package com.cloud.apim.otoroshi.extensions.eventbrokers.analytics

import io.vertx.sqlclient.{Tuple => VertxTuple}
import otoroshi.next.analytics.exporter.{AnalyticsProjection, UserAnalyticsExporterSettings}
import play.api.libs.json.*

import java.time.{Instant, OffsetDateTime, ZoneOffset}

/** reading the events of the extension into rows */
private[analytics] object Rows {

  def path(js: JsValue, p: String): JsLookupResult = p.split('.').foldLeft(JsDefined(js): JsLookupResult)((acc, k) => acc \ k)

  def str(js: JsValue, paths: String*): Option[String] =
    paths.iterator.flatMap(p => path(js, p).asOpt[String]).map(_.trim).find(_.nonEmpty)

  def long(js: JsValue, p: String): Long = path(js, p).asOpt[Long].filter(_ >= 0L).getOrElse(0L)

  def strings(js: JsValue, paths: String*): Array[String] =
    paths.iterator.map(p => path(js, p).asOpt[Seq[String]].getOrElse(Seq.empty)).find(_.nonEmpty).getOrElse(Seq.empty).toArray

  def ts(event: JsValue): OffsetDateTime = (event \ "@timestamp").asOpt[Long] match {
    case Some(millis) => OffsetDateTime.ofInstant(Instant.ofEpochMilli(millis), ZoneOffset.UTC)
    case None         => OffsetDateTime.now(ZoneOffset.UTC)
  }

  /** the columns every projection opens with (`AnalyticsProjection.commonColumns`), then `err` */
  val commonInsertColumns: Seq[String] =
    Seq("id", "ts", "env", "tenant", "teams", "route_id", "route_name", "api_id", "group_ids", "apikey_id", "user_email", "from_ip", "err")

  def insert(table: String, columns: Seq[String]): String = {
    val all = commonInsertColumns ++ columns
    s"INSERT INTO $table (${all.mkString(", ")}) VALUES (${all.indices.map(i => s"$$${i + 1}").mkString(", ")}) ON CONFLICT (id) DO NOTHING"
  }

  /** the common values: the route of the event when it has one, the location of its connection otherwise */
  def common(event: JsValue, err: Boolean): VertxTuple = {
    val tuple = VertxTuple.tuple()
    tuple.addValue(str(event, "@id").getOrElse(java.util.UUID.randomUUID().toString))
    tuple.addValue(ts(event))
    tuple.addValue(str(event, "@env").getOrElse("prod"))
    tuple.addValue(str(event, "route._loc.tenant", "connection._loc.tenant").getOrElse("default"))
    tuple.addValue(strings(event, "route._loc.teams", "connection._loc.teams"))
    tuple.addValue(str(event, "route.id").orNull)
    tuple.addValue(str(event, "route.name").orNull)
    tuple.addValue(null)
    tuple.addValue(strings(event, "route.groups"))
    tuple.addValue(str(event, "apikey.clientId").orNull)
    tuple.addValue(null)
    tuple.addValue(null)
    tuple.addValue(java.lang.Boolean.valueOf(err))
    tuple
  }

  def addLong(tuple: VertxTuple, value: Long): VertxTuple = tuple.addValue(java.lang.Long.valueOf(value))

  def create(table: String, columns: String): String =
    s"""CREATE TABLE IF NOT EXISTS $table (
       |${AnalyticsProjection.commonColumns}
       |  err             BOOLEAN     NOT NULL DEFAULT false,
       |$columns
       |);""".stripMargin

  /** a prefix of index names unique to the table */
  def indexPrefix(settings: UserAnalyticsExporterSettings, suffix: String): String =
    s"${settings.tablePrefix}_$suffix".replaceAll("[^A-Za-z0-9_]", "_")
}

/**
 * `EventBrokerTrafficReport`: what a node published and consumed for a route, a channel, an api key, a connection
 * and a topic during a window, one row each (the api key in `apikey_id`, the filter of the platform). Counts are summed over rows; the open subscriptions are a gauge
 * (the most of a key in a bucket, summed over the keys).
 */
object EventBrokersTrafficProjection extends AnalyticsProjection {

  import Rows.*

  override val id: String          = "cloud-apim.event-brokers-traffic"
  override val name: String        = "Event brokers traffic"
  override val description: String =
    "What each node published and consumed, by route, channel, connection and topic. Feeds the event brokers queries, their dashboard and the Events Studio."

  val Suffix = "cloudapim_event_brokers_traffic"

  override def accepts(event: JsValue): Boolean = (event \ "@type").asOpt[String].contains("EventBrokerTrafficReport")

  override def table(settings: UserAnalyticsExporterSettings): String = settings.prefixedTable(Suffix)

  private val columns = Seq(
    "node_id", "node_name", "connection_id", "connection_name", "broker", "channel", "topic", "apikey_name", "event_type", "content_type", "access", "webhook_id", "webhook_name", "window_ms",
    "published", "publish_failed", "consumed", "acked", "bytes_in", "bytes_out",
    "publish_batches", "publish_ms_sum", "publish_ms_max", "subscriptions_opened", "subscriptions_open",
    "delivered", "delivery_retried", "delivery_failed", "dead_lettered"
  )

  override def createTableSql(settings: UserAnalyticsExporterSettings): String = create(
    table(settings),
    """  node_id              TEXT,
      |  node_name            TEXT,
      |  connection_id        TEXT,
      |  connection_name      TEXT,
      |  broker               TEXT,
      |  channel              TEXT,
      |  topic                TEXT,
      |  apikey_name          TEXT,
      |  event_type           TEXT,
      |  content_type         TEXT,
      |  access               TEXT,
      |  webhook_id           TEXT,
      |  webhook_name         TEXT,
      |  window_ms            BIGINT      NOT NULL DEFAULT 0,
      |  published            BIGINT      NOT NULL DEFAULT 0,
      |  publish_failed       BIGINT      NOT NULL DEFAULT 0,
      |  consumed             BIGINT      NOT NULL DEFAULT 0,
      |  acked                BIGINT      NOT NULL DEFAULT 0,
      |  bytes_in             BIGINT      NOT NULL DEFAULT 0,
      |  bytes_out            BIGINT      NOT NULL DEFAULT 0,
      |  publish_batches      BIGINT      NOT NULL DEFAULT 0,
      |  publish_ms_sum       BIGINT      NOT NULL DEFAULT 0,
      |  publish_ms_max       BIGINT      NOT NULL DEFAULT 0,
      |  subscriptions_opened BIGINT      NOT NULL DEFAULT 0,
      |  subscriptions_open   BIGINT      NOT NULL DEFAULT 0,
      |  delivered            BIGINT      NOT NULL DEFAULT 0,
      |  delivery_retried     BIGINT      NOT NULL DEFAULT 0,
      |  delivery_failed      BIGINT      NOT NULL DEFAULT 0,
      |  dead_lettered        BIGINT      NOT NULL DEFAULT 0""".stripMargin
  )

  override def indexStatements(settings: UserAnalyticsExporterSettings): Seq[String] = {
    val t      = table(settings)
    val prefix = indexPrefix(settings, "cebt")
    // a table created before the api keys were counted gets their name
    (Seq("apikey_name", "event_type", "content_type", "access", "webhook_id", "webhook_name").map(c => s"ALTER TABLE $t ADD COLUMN IF NOT EXISTS $c TEXT;") ++
      Seq("delivered", "delivery_retried", "delivery_failed", "dead_lettered").map(c => s"ALTER TABLE $t ADD COLUMN IF NOT EXISTS $c BIGINT NOT NULL DEFAULT 0;")) ++
      AnalyticsProjection.commonIndexes(t, prefix) ++ Seq(
      s"CREATE INDEX IF NOT EXISTS idx_${prefix}_connection_ts ON $t (connection_id, ts DESC);",
      s"CREATE INDEX IF NOT EXISTS idx_${prefix}_channel_ts ON $t (route_id, channel, ts DESC) WHERE channel IS NOT NULL;"
    )
  }

  override def insertSql(settings: UserAnalyticsExporterSettings): String = insert(table(settings), columns)

  override def toTuple(event: JsValue): VertxTuple = {
    val tuple = common(event, err = long(event, "publish_failed") > 0)
    tuple.addValue(str(event, "node.id").orNull)
    tuple.addValue(str(event, "node.name").orNull)
    tuple.addValue(str(event, "connection.id").orNull)
    tuple.addValue(str(event, "connection.name").orNull)
    tuple.addValue(str(event, "connection.broker").orNull)
    tuple.addValue(str(event, "channel").orNull)
    tuple.addValue(str(event, "topic").orNull)
    tuple.addValue(str(event, "apikey.clientName").orNull)
    tuple.addValue(str(event, "type").orNull)
    tuple.addValue(str(event, "content_type").orNull)
    tuple.addValue(str(event, "access").orNull)
    tuple.addValue(str(event, "webhook.id").orNull)
    tuple.addValue(str(event, "webhook.name").orNull)
    Seq(
      "window.duration_ms", "published", "publish_failed", "consumed", "acked", "bytes_in", "bytes_out",
      "publish.batches", "publish.ms_sum", "publish.ms_max", "subscriptions.opened", "subscriptions.open",
      "deliveries.delivered", "deliveries.retried", "deliveries.failed", "deliveries.dead_lettered"
    ).foreach(p => addLong(tuple, long(event, p)))
    tuple
  }
}

/** `EventBrokerConnectionEvent`: each change of state of a connection on a node, one row each */
object EventBrokersConnectionsProjection extends AnalyticsProjection {

  import Rows.*

  override val id: String          = "cloud-apim.event-brokers-connections"
  override val name: String        = "Event brokers connection states"
  override val description: String =
    "Each change of state of a connection on a node (connected, unavailable, closed). Feeds the outage history of the event brokers queries and of the Events Studio."

  val Suffix = "cloudapim_event_brokers_connections"

  override def accepts(event: JsValue): Boolean = (event \ "@type").asOpt[String].contains("EventBrokerConnectionEvent")

  override def table(settings: UserAnalyticsExporterSettings): String = settings.prefixedTable(Suffix)

  private val columns = Seq("node_id", "node_name", "connection_id", "connection_name", "broker", "state", "previous_state", "error")

  override def createTableSql(settings: UserAnalyticsExporterSettings): String = create(
    table(settings),
    """  node_id         TEXT,
      |  node_name       TEXT,
      |  connection_id   TEXT,
      |  connection_name TEXT,
      |  broker          TEXT,
      |  state           TEXT,
      |  previous_state  TEXT,
      |  error           TEXT""".stripMargin
  )

  override def indexStatements(settings: UserAnalyticsExporterSettings): Seq[String] = {
    val t      = table(settings)
    val prefix = indexPrefix(settings, "cebc")
    AnalyticsProjection.commonIndexes(t, prefix) :+ s"CREATE INDEX IF NOT EXISTS idx_${prefix}_connection_ts ON $t (connection_id, ts DESC);"
  }

  override def insertSql(settings: UserAnalyticsExporterSettings): String = insert(table(settings), columns)

  /** the status of a connection says a lot more than a row needs */
  override def strip(event: JsValue): JsValue = event match {
    case obj: JsObject => obj - "status" ++ Json.obj("error" -> (obj \ "status" \ "error").asOpt[String].map(_.take(1024)))
    case other         => other
  }

  override def toTuple(event: JsValue): VertxTuple = {
    val state = str(event, "state").getOrElse("unknown")
    val tuple = common(event, err = state == "unavailable")
    tuple.addValue(str(event, "node.id").orNull)
    tuple.addValue(str(event, "node.name").orNull)
    tuple.addValue(str(event, "connection.id").orNull)
    tuple.addValue(str(event, "connection.name").orNull)
    tuple.addValue(str(event, "connection.broker").orNull)
    tuple.addValue(state)
    tuple.addValue(str(event, "previous_state").orNull)
    tuple.addValue(str(event, "error").orNull)
    tuple
  }
}
