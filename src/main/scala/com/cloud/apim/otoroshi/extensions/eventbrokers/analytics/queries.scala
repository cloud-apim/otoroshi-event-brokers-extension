package com.cloud.apim.otoroshi.extensions.eventbrokers.analytics

import otoroshi.next.analytics.exporter.AnalyticsSchema
import otoroshi.next.analytics.queries.*
import play.api.libs.json.*

import scala.concurrent.Future

/**
 * The queries of the extension: the traffic of the brokers (`EventBrokersTrafficProjection`), the states of
 * the connections (`EventBrokersConnectionsProjection`) and the calls of the events gateways (the core
 * gateway events). They show up in the widget wizard, compose into any user dashboard, can be alerted on,
 * and are what the Events Studio reads.
 *
 * Every one takes the filters of the platform (period, route, tenant, ...) and parameters of its own:
 * `channel`, `topic`, `connection`, `broker`, `connection_ids` and `route_ids` (lists, comma separated or
 * json arrays; an empty list matches nothing).
 */
object EventBrokersQueries {

  private def q(id: String, name: String, description: String, shape: AnalyticsShape, widget: String, params: Seq[QueryParam])(
      run: QueryContext => Future[QueryResult]
  ): CatalogQuery = new CatalogQuery(id, name, description, shape, widget, supportsCompare = shape == AnalyticsShape.Scalar, params = params)(run)

  // ------------------------------------------------------------------------------------------------
  // parameters
  // ------------------------------------------------------------------------------------------------

  /** what a value inlined in the sql may hold: nothing a literal could be escaped with */
  private val Literal = "^[A-Za-z0-9._~:@/*#+=-]{1,256}$".r

  private def quoted(value: String): Option[String] = Option(value).map(_.trim).filter(v => Literal.matches(v)).map(v => s"'$v'")

  private def single(ctx: QueryContext, name: String): Option[String] =
    (ctx.params \ name).asOpt[String].map(_.trim).filter(_.nonEmpty)

  private def list(ctx: QueryContext, name: String): Option[Seq[String]] =
    (ctx.params \ name).toOption.map {
      case JsArray(values) => values.toSeq.flatMap(_.asOpt[String]).map(_.trim).filter(_.nonEmpty)
      case JsString(value) => value.split(",").toSeq.map(_.trim).filter(_.nonEmpty)
      case _               => Seq.empty
    }

  private def equal(column: String, value: Option[String]): Option[String] =
    value.map(v => quoted(v).map(l => s"$column = $l").getOrElse("1 = 0"))

  private def in(column: String, values: Option[Seq[String]]): Option[String] =
    values.map { vs =>
      val literals = vs.flatMap(quoted)
      if (literals.isEmpty) "1 = 0" else s"$column IN (${literals.mkString(", ")})"
    }

  private def all(conditions: Option[String]*): String = conditions.flatten.mkString(" AND ")

  private def trafficExtra(base: String = "")(ctx: QueryContext): String = all(
    Option(base).filter(_.nonEmpty),
    equal("channel", single(ctx, "channel")),
    equal("topic", single(ctx, "topic")),
    equal("connection_id", single(ctx, "connection")),
    equal("broker", single(ctx, "broker")),
    equal("event_type", single(ctx, "type")),
    equal("content_type", single(ctx, "content_type")),
    equal("access", single(ctx, "access")),
    equal("webhook_id", single(ctx, "webhook")),
    in("connection_id", list(ctx, "connection_ids")),
    in("route_id", list(ctx, "route_ids"))
  )

  private def connectionsExtra(base: String = "")(ctx: QueryContext): String = all(
    Option(base).filter(_.nonEmpty),
    equal("connection_id", single(ctx, "connection")),
    equal("broker", single(ctx, "broker")),
    in("connection_id", list(ctx, "connection_ids"))
  )

  /** the channel of a call of an events gateway, read from its url */
  private val CallChannel = "substring(raw->>'url' from '/channels/([^/?]+)')"

  private def callsExtra(ctx: QueryContext): String = all(
    Some(s"$CallChannel IS NOT NULL"),
    equal(CallChannel, single(ctx, "channel")),
    // the channels of a broker, say
    in(CallChannel, list(ctx, "channels")),
    in("route_id", list(ctx, "route_ids"))
  )

  private val ChannelParam       = QueryParam("channel", "string", JsNull, "Only one channel of the events gateways")
  private val TopicParam         = QueryParam("topic", "string", JsNull, "Only one topic (queue, stream, ...)")
  private val ConnectionParam    = QueryParam("connection", "string", JsNull, "Only one connection (its id)")
  private val BrokerParam        = QueryParam("broker", "string", JsNull, "Only one kind of broker: kafka, rabbitmq, pulsar, redis, mqtt, artemis")
  private val ConnectionIdsParam = QueryParam("connection_ids", "string", JsNull, "Only these connections (ids, comma separated)")
  private val RouteIdsParam      = QueryParam("route_ids", "string", JsNull, "Only these routes (ids, comma separated)")
  private val TopNParam          = QueryParam("top_n", "int", JsNumber(10), "Maximum number of items returned")

  private val TypeParam         = QueryParam("type", "string", JsNull, "Only one type of event")
  private val ContentTypeParam  = QueryParam("content_type", "string", JsNull, "Only one content type (media type)")
  private val AccessParam       = QueryParam("access", "string", JsNull, "Only one access: http, ndjson, sse, websocket, request, webhook, exporter, workflow, admin")
  private val WebhookParam      = QueryParam("webhook", "string", JsNull, "Only one webhook (its id)")
  private val ChannelsParam     = QueryParam("channels", "string", JsNull, "Only these channels (comma separated)")
  private lazy val ByParam      = QueryParam("by", "string", JsString("channel"), s"What to break the traffic down by: ${Dimensions.keys.toSeq.sorted.mkString(", ")}")
  private lazy val MeasureParam = QueryParam("measure", "string", JsString("moved"), s"What to count: ${Measures.keys.toSeq.sorted.mkString(", ")}")

  private val trafficParams     = Seq(ChannelParam, TopicParam, ConnectionParam, BrokerParam, TypeParam, ContentTypeParam, AccessParam, WebhookParam, ConnectionIdsParam, RouteIdsParam)
  private val connectionsParams = Seq(ConnectionParam, BrokerParam, ConnectionIdsParam)
  private val callsParams       = Seq(ChannelParam, ChannelsParam, RouteIdsParam)

  /** what the traffic can be broken down by: the column, and the one naming it */
  val Dimensions: Map[String, (String, Option[String])] = Map(
    "channel"      -> ("channel", None),
    "topic"        -> ("topic", None),
    "apikey"       -> ("apikey_id", Some("apikey_name")),
    "connection"   -> ("connection_id", Some("connection_name")),
    "broker"       -> ("broker", None),
    "type"         -> ("event_type", None),
    "content_type" -> ("content_type", None),
    "access"       -> ("access", None),
    "webhook"      -> ("webhook_id", Some("webhook_name")),
    "node"         -> ("node_id", Some("node_name")),
    "route"        -> ("route_id", Some("route_name"))
  )

  /** what a series counts */
  val Measures: Map[String, String] = Map(
    "moved"           -> "SUM(published + consumed)",
    "published"       -> "SUM(published)",
    "consumed"        -> "SUM(consumed)",
    "refused"         -> "SUM(publish_failed)",
    "acked"           -> "SUM(acked)",
    "bytes"           -> "SUM(bytes_in + bytes_out)",
    "delivered"       -> "SUM(delivered)",
    "delivery_failed" -> "SUM(delivery_failed + dead_lettered)"
  )

  private def dimensionOf(ctx: QueryContext): (String, Option[String]) =
    single(ctx, "by").flatMap(Dimensions.get).getOrElse(Dimensions("channel"))

  private def measureOf(ctx: QueryContext): String = single(ctx, "measure").flatMap(Measures.get).getOrElse(Measures("moved"))

  private def traffic(ctx: QueryContext): String     = EventBrokersTrafficProjection.table(ctx.settings)
  private def connections(ctx: QueryContext): String = EventBrokersConnectionsProjection.table(ctx.settings)
  private def calls(ctx: QueryContext): String       = AnalyticsSchema.fullTable(ctx.settings)

  // ------------------------------------------------------------------------------------------------
  // traffic
  // ------------------------------------------------------------------------------------------------

  private val Moved         = "SUM(published + consumed)"
  private val FailureRate   = "COALESCE(100.0 * SUM(publish_failed) / NULLIF(SUM(published + publish_failed), 0), 0)"
  private val LatencyAvg    = "COALESCE(SUM(publish_ms_sum)::float8 / NULLIF(SUM(publish_batches), 0), 0)"
  private val GaugeKeys     = Seq("node_id", "route_id", "channel", "connection_id", "topic")

  private def sum(column: String, id: String, name: String, description: String): CatalogQuery =
    q(id, name, description, AnalyticsShape.Scalar, "metric", trafficParams)(ctx => Sql.scalar(traffic(ctx), s"COALESCE(SUM($column), 0)", name, trafficExtra())(ctx))

  val Traffic: Seq[CatalogQuery] = Seq(
    sum("published", "cloudapim_events_published_total", "Events published", "Events the brokers took over the period"),
    sum("consumed", "cloudapim_events_consumed_total", "Events consumed", "Events handed to the consumers (http, server-sent events, websockets, webhooks) over the period"),
    sum("acked", "cloudapim_events_acked_total", "Events acked", "Events acked to their broker over the period"),
    sum("publish_failed", "cloudapim_events_publish_failed_total", "Events refused", "Events a broker refused, or that could not reach it, over the period"),
    sum("bytes_in", "cloudapim_events_bytes_in_total", "Bytes published", "The size of the data of the events published"),
    sum("bytes_out", "cloudapim_events_bytes_out_total", "Bytes consumed", "The size of the data of the events consumed"),
    sum("subscriptions_opened", "cloudapim_events_subscriptions_opened_total", "Subscriptions opened", "Subscriptions opened over the period"),
    q("cloudapim_events_publish_failure_rate", "Publish failure rate (%)", "The share of the events published that a broker refused", AnalyticsShape.Scalar, "metric", trafficParams)(ctx =>
      Sql.scalar(traffic(ctx), FailureRate, "Publish failure rate (%)", trafficExtra(), asDouble = true)(ctx)
    ),
    q("cloudapim_events_publish_latency_avg", "Publish latency (ms)", "How long a broker took to take a batch of events, on average", AnalyticsShape.Scalar, "metric", trafficParams)(ctx =>
      Sql.scalar(traffic(ctx), LatencyAvg, "Publish latency (ms)", trafficExtra(), asDouble = true)(ctx)
    ),
    q("cloudapim_events_publish_latency_max", "Slowest publish (ms)", "The longest a broker took to take a batch of events", AnalyticsShape.Scalar, "metric", trafficParams)(ctx =>
      Sql.scalar(traffic(ctx), "COALESCE(MAX(publish_ms_max), 0)", "Slowest publish (ms)", trafficExtra())(ctx)
    ),
    q("cloudapim_events_channels_active", "Active channels", "Channels of events gateways that moved events over the period", AnalyticsShape.Scalar, "metric", trafficParams)(ctx =>
      Sql.scalar(traffic(ctx), "COUNT(DISTINCT route_id || '/' || channel)", "Active channels", trafficExtra("channel IS NOT NULL"))(ctx)
    ),
    q("cloudapim_events_traffic_over_time", "Events over time", "Published, consumed and refused, over time", AnalyticsShape.Timeseries, "area", trafficParams)(ctx =>
      Sql.series(traffic(ctx), Seq("published" -> "SUM(published)", "consumed" -> "SUM(consumed)", "refused" -> "SUM(publish_failed)"), trafficExtra())(ctx)
    ),
    q("cloudapim_events_published_over_time", "Events published over time", "Events the brokers took, over time", AnalyticsShape.Timeseries, "area", trafficParams)(ctx =>
      Sql.series(traffic(ctx), Seq("published" -> "SUM(published)"), trafficExtra())(ctx)
    ),
    q("cloudapim_events_consumed_over_time", "Events consumed over time", "Events handed to the consumers, over time", AnalyticsShape.Timeseries, "area", trafficParams)(ctx =>
      Sql.series(traffic(ctx), Seq("consumed" -> "SUM(consumed)"), trafficExtra())(ctx)
    ),
    q("cloudapim_events_failures_over_time", "Refused events over time", "Events a broker refused, over time", AnalyticsShape.Timeseries, "line", trafficParams)(ctx =>
      Sql.series(traffic(ctx), Seq("refused" -> "SUM(publish_failed)"), trafficExtra())(ctx)
    ),
    q("cloudapim_events_bytes_over_time", "Bytes over time", "The size of the data published and consumed, over time", AnalyticsShape.Timeseries, "area", trafficParams)(ctx =>
      Sql.series(traffic(ctx), Seq("in" -> "SUM(bytes_in)", "out" -> "SUM(bytes_out)"), trafficExtra())(ctx)
    ),
    q("cloudapim_events_publish_latency_over_time", "Publish latency over time (ms)", "How long the brokers took to take a batch: on average, and the slowest", AnalyticsShape.Timeseries, "line", trafficParams)(ctx =>
      Sql.series(traffic(ctx), Seq("average" -> LatencyAvg, "slowest" -> "COALESCE(MAX(publish_ms_max), 0)"), trafficExtra(), asDouble = true)(ctx)
    ),
    q("cloudapim_events_subscribers_over_time", "Open subscriptions over time", "The consumers connected (http, server-sent events, websockets, webhooks), over time", AnalyticsShape.Timeseries, "area", trafficParams)(ctx =>
      Sql.gauge(traffic(ctx), "subscriptions_open", GaugeKeys, trafficExtra())(ctx)
    ),
    q("cloudapim_events_by_channel_over_time", "Events by channel over time", "Published and consumed, for the busiest channels", AnalyticsShape.Timeseries, "line", trafficParams :+ TopNParam)(ctx =>
      Sql.seriesByKey(traffic(ctx), "channel", Moved, trafficExtra())(ctx)
    ),
    q("cloudapim_events_by_topic_over_time", "Events by topic over time", "Published and consumed, for the busiest topics", AnalyticsShape.Timeseries, "line", trafficParams :+ TopNParam)(ctx =>
      Sql.seriesByKey(traffic(ctx), "topic", Moved, trafficExtra())(ctx)
    ),
    q("cloudapim_events_top_channels", "Busiest channels", "Channels of events gateways by events published and consumed", AnalyticsShape.TopN, "bar", trafficParams :+ TopNParam)(ctx =>
      Sql.topN(traffic(ctx), "channel", Moved, trafficExtra("channel IS NOT NULL"))(ctx)
    ),
    q("cloudapim_events_top_topics", "Busiest topics", "Topics, queues and streams by events published and consumed", AnalyticsShape.TopN, "bar", trafficParams :+ TopNParam)(ctx =>
      Sql.topN(traffic(ctx), "topic", Moved, trafficExtra())(ctx)
    ),
    q("cloudapim_events_top_routes", "Busiest routes", "Routes by events published and consumed", AnalyticsShape.TopN, "bar", trafficParams :+ TopNParam)(ctx =>
      Sql.topN(traffic(ctx), "route_id", Moved, trafficExtra("route_id IS NOT NULL"), labelField = Some("route_name"))(ctx)
    ),
    q("cloudapim_events_top_apikeys", "Busiest api keys", "The consumers of the event apis: their api keys, by events published and consumed", AnalyticsShape.TopN, "bar", trafficParams :+ TopNParam)(ctx =>
      Sql.topN(traffic(ctx), "apikey_id", Moved, trafficExtra("apikey_id IS NOT NULL"), labelField = Some("apikey_name"))(ctx)
    ),
    q("cloudapim_events_by_connection", "Events by connection", "Published and consumed, by connection", AnalyticsShape.Pie, "donut", trafficParams)(ctx =>
      Sql.pie(traffic(ctx), "COALESCE(connection_name, connection_id)", "Events by connection", Moved, trafficExtra())(ctx)
    ),
    q("cloudapim_events_by_broker", "Events by broker", "Published and consumed, by kind of broker", AnalyticsShape.Pie, "pie", trafficParams)(ctx =>
      Sql.pie(traffic(ctx), "broker", "Events by broker", Moved, trafficExtra())(ctx)
    ),
    q("cloudapim_events_by_node", "Events by node", "Published and consumed, by Otoroshi node", AnalyticsShape.Pie, "pie", trafficParams)(ctx =>
      Sql.pie(traffic(ctx), "COALESCE(node_name, node_id)", "Events by node", Moved, trafficExtra())(ctx)
    ),
    q("cloudapim_events_breakdown", "Traffic by…", "The traffic broken down by channel, topic, api key, connection, broker, type, content type, access, webhook, node or route (`by`)", AnalyticsShape.Table, "table", trafficParams ++ Seq(ByParam, TopNParam))(ctx => {
      val (key, label) = dimensionOf(ctx)
      Sql.breakdown(
        traffic(ctx),
        key,
        label,
        Seq(
          ("published", "SUM(published)", false),
          ("consumed", "SUM(consumed)", false),
          ("refused", "SUM(publish_failed)", false),
          ("acked", "SUM(acked)", false),
          ("failure_rate", FailureRate, true),
          ("latency_ms", LatencyAvg, true),
          ("bytes_in", "SUM(bytes_in)", false),
          ("bytes_out", "SUM(bytes_out)", false),
          ("subscriptions", "SUM(subscriptions_opened)", false),
          ("delivered", "SUM(delivered)", false),
          ("delivery_retried", "SUM(delivery_retried)", false),
          ("delivery_failed", "SUM(delivery_failed)", false),
          ("dead_lettered", "SUM(dead_lettered)", false)
        ),
        // the subscriptions themselves have no type nor content type: they are not events
        trafficExtra(if (key == "topic" || key == "connection_id" || key == "broker" || key == "node_id") "" else s"$key IS NOT NULL")
      )(ctx)
    }),
    q("cloudapim_events_series_by", "Traffic over time by…", "The busiest channels, topics, api keys, ... (`by`) over time, counting what `measure` says", AnalyticsShape.Timeseries, "line", trafficParams ++ Seq(ByParam, MeasureParam, TopNParam))(ctx => {
      val (key, label) = dimensionOf(ctx)
      Sql.seriesByKey(traffic(ctx), label.map(l => s"COALESCE($l, $key)").getOrElse(key), measureOf(ctx), trafficExtra())(ctx)
    }),
    sum("delivered", "cloudapim_events_webhook_delivered_total", "Webhook deliveries", "Events the webhooks delivered to their endpoints"),
    q("cloudapim_events_webhook_failed_total", "Webhook failures", "Events the webhooks gave up on (dead-lettered or not)", AnalyticsShape.Scalar, "metric", trafficParams)(ctx =>
      Sql.scalar(traffic(ctx), "COALESCE(SUM(delivery_failed), 0)", "Webhook failures", trafficExtra())(ctx)
    ),
    q("cloudapim_events_webhook_deliveries_over_time", "Webhook deliveries over time", "Delivered, retried, given up and dead-lettered, over time", AnalyticsShape.Timeseries, "area", trafficParams)(ctx =>
      Sql.series(
        traffic(ctx),
        Seq("delivered" -> "SUM(delivered)", "retried" -> "SUM(delivery_retried)", "failed" -> "SUM(delivery_failed)", "dead lettered" -> "SUM(dead_lettered)"),
        trafficExtra()
      )(ctx)
    ),
    q("cloudapim_events_channels_table", "Channels", "Every channel of the events gateways: what it published, consumed, refused, and how fast", AnalyticsShape.Table, "table", trafficParams :+ TopNParam)(ctx =>
      Sql.table(
        traffic(ctx),
        "channel",
        "channel",
        Seq(
          ("published", "SUM(published)", false),
          ("consumed", "SUM(consumed)", false),
          ("refused", "SUM(publish_failed)", false),
          ("acked", "SUM(acked)", false),
          ("latency_ms", LatencyAvg, true)
        ),
        trafficExtra("channel IS NOT NULL")
      )(ctx)
    ),
    q("cloudapim_events_topics_table", "Topics", "Every topic: what was published, consumed, refused, and how fast", AnalyticsShape.Table, "table", trafficParams :+ TopNParam)(ctx =>
      Sql.table(
        traffic(ctx),
        "topic",
        "topic",
        Seq(
          ("published", "SUM(published)", false),
          ("consumed", "SUM(consumed)", false),
          ("refused", "SUM(publish_failed)", false),
          ("latency_ms", LatencyAvg, true)
        ),
        trafficExtra()
      )(ctx)
    )
  )

  // ------------------------------------------------------------------------------------------------
  // connections
  // ------------------------------------------------------------------------------------------------

  val Connections: Seq[CatalogQuery] = Seq(
    q("cloudapim_events_connection_outages_total", "Connection outages", "Times a connection became unavailable on a node", AnalyticsShape.Scalar, "metric", connectionsParams)(ctx =>
      Sql.scalar(connections(ctx), "COUNT(*)", "Connection outages", connectionsExtra("state = 'unavailable'"))(ctx)
    ),
    q("cloudapim_events_connection_outages_over_time", "Connection outages over time", "Times a connection became unavailable on a node, over time", AnalyticsShape.Timeseries, "line", connectionsParams)(ctx =>
      Sql.series(connections(ctx), Seq("outages" -> "COUNT(*) FILTER (WHERE state = 'unavailable')"), connectionsExtra())(ctx)
    ),
    q("cloudapim_events_outages_by_connection", "Outages by connection", "Connections by times they became unavailable", AnalyticsShape.TopN, "bar", connectionsParams :+ TopNParam)(ctx =>
      Sql.topN(connections(ctx), "connection_id", "COUNT(*)", connectionsExtra("state = 'unavailable'"), labelField = Some("connection_name"))(ctx)
    ),
    q("cloudapim_events_connection_changes", "Connection states", "The latest changes of state of the connections, on each node", AnalyticsShape.Table, "table", connectionsParams :+ TopNParam)(ctx =>
      Sql.latest(
        connections(ctx),
        Seq(
          "connection" -> "COALESCE(connection_name, connection_id)",
          "broker"     -> "broker",
          "state"      -> "state",
          "previous"   -> "previous_state",
          "node"       -> "COALESCE(node_name, node_id)",
          "error"      -> "error"
        ),
        connectionsExtra()
      )(ctx)
    )
  )

  // ------------------------------------------------------------------------------------------------
  // the calls of the events gateways
  // ------------------------------------------------------------------------------------------------

  val Calls: Seq[CatalogQuery] = Seq(
    q("cloudapim_events_calls_total", "Calls", "Calls of the channels of events gateways", AnalyticsShape.Scalar, "metric", callsParams)(ctx =>
      Sql.scalar(calls(ctx), "COUNT(*)", "Calls", callsExtra)(ctx)
    ),
    q("cloudapim_events_calls_errors_total", "Calls in error", "Calls of the channels of events gateways answered with an error", AnalyticsShape.Scalar, "metric", callsParams)(ctx =>
      Sql.scalar(calls(ctx), "COUNT(*)", "Calls in error", c => s"${callsExtra(c)} AND status >= 400")(ctx)
    ),
    q("cloudapim_events_calls_over_time", "Calls over time", "Calls of the channels, and the ones in error, over time", AnalyticsShape.Timeseries, "area", callsParams)(ctx =>
      Sql.series(calls(ctx), Seq("calls" -> "COUNT(*)", "errors" -> "COUNT(*) FILTER (WHERE status >= 400)"), callsExtra)(ctx)
    ),
    q("cloudapim_events_calls_duration_over_time", "Call duration over time (ms)", "How long the calls of the channels took: on average, and the 95th percentile", AnalyticsShape.Timeseries, "line", callsParams)(ctx =>
      Sql.series(
        calls(ctx),
        Seq("average" -> "COALESCE(AVG(duration_ms), 0)", "p95" -> "COALESCE(percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_ms), 0)"),
        callsExtra,
        asDouble = true
      )(ctx)
    ),
    q("cloudapim_events_calls_by_status", "Calls by status", "Calls of the channels, by http status", AnalyticsShape.Pie, "donut", callsParams)(ctx =>
      Sql.pie(calls(ctx), "status::text", "Calls by status", "COUNT(*)", callsExtra)(ctx)
    ),
    q("cloudapim_events_calls_by_apikey", "Calls by api key", "Calls of the channels, by api key", AnalyticsShape.TopN, "bar", callsParams :+ TopNParam)(ctx =>
      Sql.topN(calls(ctx), "apikey_id", "COUNT(*)", c => s"${callsExtra(c)} AND apikey_id IS NOT NULL")(ctx)
    ),
    q("cloudapim_events_recent_calls", "Recent calls", "The latest calls of the channels of events gateways", AnalyticsShape.Table, "table", callsParams :+ TopNParam)(ctx =>
      Sql.latest(
        calls(ctx),
        Seq(
          "method"      -> "method",
          "channel"     -> CallChannel,
          "url"         -> "raw->>'url'",
          "status"      -> "status",
          // why it was refused, when it was (see `PluginUtils.answered`)
          "error"       -> "raw->>'gwError'",
          "duration_ms" -> "duration_ms",
          "apikey"      -> "apikey_id",
          "from"        -> "from_ip"
        ),
        callsExtra
      )(ctx)
    ),
    q("cloudapim_events_calls_by_channel", "Calls by channel", "Calls of the channels of events gateways", AnalyticsShape.TopN, "bar", callsParams :+ TopNParam)(ctx =>
      Sql.topN(calls(ctx), CallChannel, "COUNT(*)", callsExtra)(ctx)
    ),
    q("cloudapim_events_calls_errors_by_channel", "Errors by channel", "Calls of the channels of events gateways answered with an error", AnalyticsShape.TopN, "bar", callsParams :+ TopNParam)(ctx =>
      Sql.topN(calls(ctx), CallChannel, "COUNT(*)", c => s"${callsExtra(c)} AND status >= 400")(ctx)
    )
  )

  val all: Seq[AnalyticsQuery] = Traffic ++ Connections ++ Calls
}
