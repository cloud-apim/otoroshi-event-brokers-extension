package com.cloud.apim.otoroshi.extensions.eventbrokers

import com.cloud.apim.otoroshi.extensions.eventbrokers.analytics.{EventBrokersConnectionsProjection, EventBrokersQueries, EventBrokersTrafficProjection}
import otoroshi.next.analytics.exporter.UserAnalyticsExporterSettings
import play.api.libs.json.*

/** the windows of the traffic reports, and what the projections make of the events */
class TrafficReportsSuite extends munit.FunSuite {

  val scope = TrafficScope(Some("route_1"), Some("orders"))

  test("the api key of the caller is a dimension of the reports") {
    val reports = new TrafficReports()
    val key     = reports.key(scope.copy(apikey = Some("k1")), "c1", Some("orders.v1"))
    assertEquals(key.apikey, Some("k1"))
    reports.window(key).published.addAndGet(1)
    reports.window(reports.key(scope, "c1", Some("orders.v1"))).published.addAndGet(2)
    assertEquals(reports.drain().map(d => (d._1.apikey, d._2.published)).toSet, Set[(Option[String], Long)](Some("k1") -> 1L, None -> 2L))
  }

  test("the type, the content type, the access and the webhook are dimensions of the reports, types and content types capped") {
    val reports = new TrafficReports(maxTopics = 1)
    val scope2  = scope.copy(access = Some("sse"), webhook = Some("w1"))
    val key     = reports.key(scope2, "c1", None, Some(EventFacts(Some("order.created"), Some("application/json"), 10)))
    assertEquals((key.eventType, key.contentType, key.access, key.webhook), (Some("order.created"), Some("application/json"), Some("sse"), Some("w1")))
    assertEquals(reports.key(scope2, "c1", None, Some(EventFacts(Some("order.paid"), Some("text/plain"), 1))).eventType, Some("*"))
    assertEquals(reports.key(scope2, "c1", None, Some(EventFacts(Some("order.paid"), Some("text/plain"), 1))).contentType, Some("*"))
    // the subscriptions themselves are not events
    assertEquals(reports.key(scope2, "c1", None).eventType, None)
  }

  test("what the binding of a cloudevent says of its content type: its media type alone") {
    val event = CloudEvent.generated("/s", "t").copy(datacontenttype = Some("Application/JSON; charset=utf-8"))
    assertEquals(EventFacts.of(event, 3), EventFacts(Some("t"), Some("application/json"), 3))
  }

  test("a window says what moved since the last drain, then starts again") {
    val reports = new TrafficReports()
    val window  = reports.window(reports.key(scope, "c1", Some("orders.v1")))
    window.published.addAndGet(3)
    window.consumed.addAndGet(2)
    val first   = reports.drain()
    assertEquals(first.map(_._1), Seq(TrafficKey(Some("route_1"), Some("orders"), "c1", Some("orders.v1"))))
    assertEquals(first.head._2.published, 3L)
    assertEquals(first.head._2.consumed, 2L)
    // nothing moved since: forgotten
    assertEquals(reports.drain(), Seq.empty)
  }

  test("a key with a subscription open is reported while it stays open, even idle") {
    val reports = new TrafficReports()
    val key     = reports.key(scope, "c1", None)
    reports.window(key).subscriptionsOpen.incrementAndGet()
    reports.window(key).subscriptionsOpened.incrementAndGet()
    assertEquals(reports.drain().map(d => (d._2.subscriptionsOpened, d._2.subscriptionsOpen)), Seq((1L, 1L)))
    assertEquals(reports.drain().map(d => (d._2.subscriptionsOpened, d._2.subscriptionsOpen)), Seq((0L, 1L)))
    reports.window(key).subscriptionsOpen.decrementAndGet()
    assertEquals(reports.drain(), Seq.empty)
  }

  test("past the most topics of a window, the others are counted under *") {
    val reports = new TrafficReports(maxTopics = 2)
    assertEquals(reports.key(scope, "c1", Some("a")).topic, Some("a"))
    assertEquals(reports.key(scope, "c1", Some("b")).topic, Some("b"))
    assertEquals(reports.key(scope, "c1", Some("a")).topic, Some("a"))
    assertEquals(reports.key(scope, "c1", Some("c")).topic, Some("*"))
    // another route, channel or connection has its own
    assertEquals(reports.key(scope, "c2", Some("c")).topic, Some("c"))
    assertEquals(reports.key(TrafficScope.none, "c1", Some("c")).topic, Some("c"))
    // and a new window starts again
    reports.drain()
    assertEquals(reports.key(scope, "c1", Some("c")).topic, Some("c"))
  }

  test("the topic of a call: the first option naming where it goes") {
    assertEquals(TrafficScope.topicOf(Json.obj("topic" -> "t", "queue" -> "q")), Some("t"))
    assertEquals(TrafficScope.topicOf(Json.obj("queue" -> "q")), Some("q"))
    assertEquals(TrafficScope.topicOf(Json.obj("exchange" -> "x", "routing_key" -> "k")), Some("k"))
    assertEquals(TrafficScope.topicOf(Json.obj("topic" -> " ")), None)
    assertEquals(TrafficScope.topicOf(Json.obj()), None)
  }

  def columns(insert: String): Seq[String] = insert.split("\\) VALUES").head.split("\\(", 2)(1).split(",").map(_.trim).toSeq

  test("a traffic report is one row, with every column the insert names") {
    val settings = UserAnalyticsExporterSettings()
    val tuple    = EventBrokersTrafficProjection.toTuple(EventBrokersTrafficProjection.strip(AnalyticsSamples.traffic(id = "r1")))
    val names    = columns(EventBrokersTrafficProjection.insertSql(settings))
    assertEquals(tuple.size(), names.size)
    val row      = names.zipWithIndex.map((n, i) => n -> tuple.getValue(i)).toMap
    assertEquals(row("tenant"), "acme")
    assertEquals(row("route_id"), "route_1")
    assertEquals(row("channel"), "orders")
    assertEquals(row("topic"), "orders.v1")
    assertEquals(row("connection_id"), "c1")
    assertEquals(row("broker"), "kafka")
    assertEquals(row("published"), java.lang.Long.valueOf(10))
    assertEquals(row("publish_ms_sum"), java.lang.Long.valueOf(40))
    assertEquals(row("subscriptions_open"), java.lang.Long.valueOf(2))
    assertEquals(row("err"), java.lang.Boolean.TRUE)
    assertEquals(row("group_ids").asInstanceOf[Array[String]].toSeq, Seq("default"))
    assertEquals(row("apikey_id"), null)
    val withKey = EventBrokersTrafficProjection.toTuple(AnalyticsSamples.traffic(id = "r3", apikey = Some("k1" -> "billing")))
    val keyed   = names.zipWithIndex.map((n, i) => n -> withKey.getValue(i)).toMap
    assertEquals(keyed("apikey_id"), "k1")
    assertEquals(keyed("apikey_name"), "billing")
    val full    = EventBrokersTrafficProjection.toTuple(
      AnalyticsSamples.traffic(id = "r4", eventType = Some("order.created"), contentType = Some("application/json"), access = Some("sse"), webhook = Some("w1" -> "crm"), deliveries = (5, 2, 1, 1))
    )
    val all     = names.zipWithIndex.map((n, i) => n -> full.getValue(i)).toMap
    assertEquals((all("event_type"), all("content_type"), all("access"), all("webhook_id"), all("webhook_name")), ("order.created", "application/json", "sse", "w1", "crm"))
    assertEquals((all("delivered"), all("delivery_retried"), all("delivery_failed"), all("dead_lettered")), (java.lang.Long.valueOf(5), java.lang.Long.valueOf(2), java.lang.Long.valueOf(1), java.lang.Long.valueOf(1)))
    assert(EventBrokersTrafficProjection.accepts(AnalyticsSamples.traffic(id = "r1")))
    assert(!EventBrokersTrafficProjection.accepts(AnalyticsSamples.connection("x", "connected")))
  }

  test("a report without a route is located where its connection is") {
    val tuple = EventBrokersTrafficProjection.toTuple(AnalyticsSamples.traffic(id = "r2", route = false))
    val names = columns(EventBrokersTrafficProjection.insertSql(UserAnalyticsExporterSettings()))
    val row   = names.zipWithIndex.map((n, i) => n -> tuple.getValue(i)).toMap
    assertEquals(row("tenant"), "acme")
    assertEquals(row("route_id"), null)
  }

  test("a connection event is one row, its status cut down to its error") {
    val event = AnalyticsSamples.connection("e1", "unavailable", error = Some("connection refused"))
    val strip = EventBrokersConnectionsProjection.strip(event)
    assertEquals((strip \ "status").toOption, None)
    val tuple = EventBrokersConnectionsProjection.toTuple(strip)
    val names = columns(EventBrokersConnectionsProjection.insertSql(UserAnalyticsExporterSettings()))
    assertEquals(tuple.size(), names.size)
    val row   = names.zipWithIndex.map((n, i) => n -> tuple.getValue(i)).toMap
    assertEquals(row("state"), "unavailable")
    assertEquals(row("previous_state"), "connected")
    assertEquals(row("error"), "connection refused")
    assertEquals(row("err"), java.lang.Boolean.TRUE)
    assertEquals(row("tenant"), "acme")
  }

  test("every query has a unique id in the namespace of the extension") {
    val ids = EventBrokersQueries.all.map(_.id)
    assertEquals(ids.distinct.size, ids.size)
    assert(ids.forall(_.startsWith("cloudapim_events_")), ids.toString)
  }
}

/** events shaped after what the extension sends */
object AnalyticsSamples {

  def now: Long = System.currentTimeMillis() - 2 * 60 * 1000L

  private val connectionJson = Json.obj("id" -> "c1", "name" -> "Main kafka", "broker" -> "kafka", "_loc" -> Json.obj("tenant" -> "acme", "teams" -> Json.arr("red")))

  def traffic(
      id: String,
      route: Boolean = true,
      channel: Option[String] = Some("orders"),
      topic: Option[String] = Some("orders.v1"),
      connection: JsObject = connectionJson,
      published: Long = 10,
      consumed: Long = 7,
      failed: Long = 1,
      open: Long = 2,
      node: String = "node-1",
      at: Long = now,
      apikey: Option[(String, String)] = None,
      eventType: Option[String] = None,
      contentType: Option[String] = None,
      access: Option[String] = None,
      webhook: Option[(String, String)] = None,
      deliveries: (Long, Long, Long, Long) = (0L, 0L, 0L, 0L)
  ): JsObject = Json.obj(
    "@id"            -> id,
    "@timestamp"     -> at,
    "@type"          -> "EventBrokerTrafficReport",
    "@product"       -> "otoroshi",
    "@env"           -> "prod",
    "node"           -> Json.obj("id" -> node, "name" -> node),
    "window"         -> Json.obj("from" -> (at - 30000), "to" -> at, "duration_ms" -> 30000),
    "route"          -> (if (route) Json.obj("id" -> "route_1", "name" -> "Shop events", "_loc" -> Json.obj("tenant" -> "acme", "teams" -> Json.arr("red")), "groups" -> Json.arr("default")) else JsNull),
    "connection"     -> connection,
    "channel"        -> channel,
    "topic"          -> topic,
    "apikey"         -> apikey.map((id, name) => Json.obj("clientId" -> id, "clientName" -> name)),
    "type"           -> eventType,
    "content_type"   -> contentType,
    "access"         -> access,
    "webhook"        -> webhook.map((id, name) => Json.obj("id" -> id, "name" -> name)),
    "deliveries"     -> Json.obj("delivered" -> deliveries._1, "retried" -> deliveries._2, "failed" -> deliveries._3, "dead_lettered" -> deliveries._4),
    "published"      -> published,
    "publish_failed" -> failed,
    "consumed"       -> consumed,
    "acked"          -> consumed,
    "bytes_in"       -> published * 100,
    "bytes_out"      -> consumed * 100,
    "publish"        -> Json.obj("batches" -> 4, "ms_sum" -> 40, "ms_max" -> 25),
    "subscriptions"  -> Json.obj("opened" -> 1, "open" -> open)
  )

  def connection(id: String, state: String, error: Option[String] = None, previous: String = "connected", at: Long = now): JsObject = Json.obj(
    "@id"            -> id,
    "@timestamp"     -> at,
    "@type"          -> "EventBrokerConnectionEvent",
    "@product"       -> "otoroshi",
    "@env"           -> "prod",
    "connection"     -> connectionJson,
    "node"           -> Json.obj("id" -> "node-1", "name" -> "node-1"),
    "previous_state" -> previous,
    "state"          -> state,
    "status"         -> Json.obj("state" -> state, "error" -> error, "failures" -> 3)
  )
}
