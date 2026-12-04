package com.cloud.apim.otoroshi.extensions.eventbrokers.it

import com.cloud.apim.otoroshi.extensions.eventbrokers.AnalyticsSamples
import com.cloud.apim.otoroshi.extensions.eventbrokers.analytics.{EventBrokersConnectionsProjection, EventBrokersQueries, EventBrokersTrafficProjection}
import io.vertx.pgclient.{PgBuilder, PgConnectOptions}
import io.vertx.sqlclient.{Pool, PoolOptions, Tuple => VertxTuple}
import org.testcontainers.containers.wait.strategy.Wait
import otoroshi.env.Env
import otoroshi.next.analytics.exporter.{AnalyticsProjection, AnalyticsSchema, UserAnalyticsExporterSettings}
import otoroshi.next.analytics.queries.{Bucket, Filters, QueryResult}
import play.api.libs.json.*

import java.time.{Instant, OffsetDateTime, ZoneOffset}
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future, Promise}
import scala.jdk.CollectionConverters.*

/**
 * The catalogue, executed against the tables the projections create: the sql is assembled at runtime,
 * compiling it proves nothing. Every query runs under every filter the console can set.
 */
class EventBrokersQueriesSuite extends munit.FunSuite {

  import AnalyticsSamples.*

  override def munitIgnore: Boolean = !DockerSupport.available
  override val munitTimeout         = 5.minutes

  private given ec: ExecutionContext = ExecutionContext.global
  // the queries never read the environment
  private given Env                  = null

  private var container: Container = null
  private var pool: Pool           = null
  private lazy val settings        = UserAnalyticsExporterSettings(
    host = container.getHost,
    port = container.getMappedPort(5432),
    database = "otoroshi",
    user = "otoroshi",
    password = "otoroshi"
  )

  private def await[A](f: Future[A]): A = Await.result(f, 60.seconds)

  private def exec(sql: String, values: VertxTuple = VertxTuple.tuple()): Unit = {
    val p = Promise[Unit]()
    pool.preparedQuery(sql).execute(values).onComplete(ar => if (ar.succeeded()) p.trySuccess(()) else p.tryFailure(ar.cause()))
    await(p.future)
  }

  private def insert(projection: AnalyticsProjection, events: Seq[JsObject]): Unit = {
    val rows: java.util.List[VertxTuple] = events.map(e => projection.toTuple(projection.strip(e))).asJava
    val p                                = Promise[Unit]()
    pool.preparedQuery(projection.insertSql(settings)).executeBatch(rows).onComplete(ar => if (ar.succeeded()) p.trySuccess(()) else p.tryFailure(ar.cause()))
    await(p.future)
  }

  private val redis = Json.obj("id" -> "c2", "name" -> "Cache", "broker" -> "redis", "_loc" -> Json.obj("tenant" -> "acme", "teams" -> Json.arr("red")))

  private val reports = Seq(
    traffic("r1", published = 10, consumed = 7, failed = 1, open = 2, node = "node-1", apikey = Some("k1" -> "billing"), eventType = Some("order.created"), contentType = Some("application/json"), access = Some("http")),
    traffic("r2", published = 5, consumed = 0, failed = 0, open = 1, node = "node-2", eventType = Some("order.paid"), contentType = Some("text/plain"), access = Some("websocket")),
    traffic("r3", channel = Some("payments"), topic = Some("payments.v1"), published = 20, consumed = 20, failed = 0, open = 0),
    traffic("r4", route = false, channel = None, topic = Some("webhooks-in"), connection = redis, published = 0, consumed = 3, failed = 0, open = 0, access = Some("webhook"), webhook = Some("w1" -> "crm"), deliveries = (2, 1, 1, 0))
  )

  override def beforeAll(): Unit = if (!munitIgnore) {
    container = new Container("postgres:16-alpine")
      .withExposedPorts(Integer.valueOf(5432))
      .withEnv("POSTGRES_USER", "otoroshi")
      .withEnv("POSTGRES_PASSWORD", "otoroshi")
      .withEnv("POSTGRES_DB", "otoroshi")
      .waitingFor(Wait.forLogMessage(".*database system is ready to accept connections.*\\n", 2))
    container.start()
    pool = PgBuilder
      .pool()
      .connectingTo(new PgConnectOptions().setHost(settings.host).setPort(settings.port).setDatabase(settings.database).setUser(settings.user).setPassword(settings.password))
      .`with`(new PoolOptions().setMaxSize(4))
      .build()
    exec(s"CREATE SCHEMA IF NOT EXISTS ${settings.schema}")
    exec(AnalyticsSchema.createTableSql(settings))
    Seq(EventBrokersTrafficProjection, EventBrokersConnectionsProjection).foreach { p =>
      exec(p.createTableSql(settings))
      p.indexStatements(settings).foreach(exec(_))
    }
    insert(EventBrokersTrafficProjection, reports)
    insert(EventBrokersConnectionsProjection, Seq(connection("e1", "unavailable", Some("refused")), connection("e2", "connected", previous = "unavailable")))
    // three calls of an events gateway, and one of another route
    Seq(
      ("g1", "route_1", "GET", "http://shop.oto.tools/channels/orders/events?x=1", 200),
      ("g2", "route_1", "POST", "http://shop.oto.tools/channels/orders/events", 200),
      ("g3", "route_1", "POST", "http://shop.oto.tools/channels/payments/events", 403),
      ("g4", "route_2", "GET", "http://other.oto.tools/hello", 200)
    ).foreach { (id, route, method, url, status) =>
      exec(
        s"INSERT INTO ${AnalyticsSchema.fullTable(settings)} (id, ts, tenant, route_id, method, status, err, duration_ms, raw) VALUES ($$1, $$2, 'acme', $$3, $$4, $$5, $$6, 12, $$7::text::jsonb)",
        VertxTuple.of(id, OffsetDateTime.ofInstant(Instant.ofEpochMilli(now), ZoneOffset.UTC), route, method, Short.box(status.toShort), Boolean.box(status >= 400), Json.stringify(Json.obj("url" -> url) ++ (if (status >= 400) Json.obj("gwError" -> "the api key cannot publish on 'payments'") else Json.obj())))
      )
    }
  }

  override def afterAll(): Unit = {
    if (pool != null) pool.close()
    if (container != null) container.stop()
  }

  private def period = Filters(from = Instant.now().minusSeconds(3600), to = Instant.now().plusSeconds(60))

  private def run(id: String, filters: Filters = period, params: JsObject = Json.obj()): QueryResult = {
    val query = EventBrokersQueries.all.find(_.id == id).getOrElse(fail(s"no query $id"))
    await(query.execute(filters, params, Bucket.OneMinute, settings, pool))
  }

  private def value(r: QueryResult): Double = (r.data \ "value").as[Double]

  private def items(r: QueryResult): Seq[JsValue] = (r.data \ "items").as[Seq[JsValue]]

  test("every query runs, under every filter and parameter the console can set") {
    val filters = Seq(
      period,
      period.copy(tenant = Some("acme")),
      period.copy(routeId = Some("route_1"), apiId = Some("api_1"), groupId = Some("default")),
      period.copy(apikeyId = Some("key_1"), err = Some(true))
    )
    val params  = Seq(
      Json.obj(),
      Json.obj("channel" -> "orders", "topic" -> "orders.v1", "connection" -> "c1", "broker" -> "kafka", "top_n" -> 3),
      Json.obj("connection_ids" -> Json.arr("c1", "c2"), "route_ids" -> "route_1,route_2"),
      Json.obj("connection_ids" -> Json.arr(), "channel" -> "x' OR '1'='1"),
      Json.obj("type" -> "order.created", "content_type" -> "application/json", "access" -> "sse", "webhook" -> "w1", "channels" -> "orders,payments", "measure" -> "consumed")
    ) ++ EventBrokersQueries.Dimensions.keys.toSeq.sorted.map(by => Json.obj("by" -> by)) ++ EventBrokersQueries.Measures.keys.toSeq.map(m => Json.obj("measure" -> m, "by" -> "type"))
    for {
      query <- EventBrokersQueries.all
      f     <- filters
      p     <- params
    } {
      val result = await(query.execute(f, p, Bucket.OneMinute, settings, pool))
      assertEquals(result.shape, query.shape, query.id)
    }
  }

  test("the traffic: published, consumed, refused, failure rate, latency") {
    assertEquals(value(run("cloudapim_events_published_total")), 35.0)
    assertEquals(value(run("cloudapim_events_consumed_total")), 30.0)
    assertEquals(value(run("cloudapim_events_publish_failed_total")), 1.0)
    assertEqualsDouble(value(run("cloudapim_events_publish_failure_rate")), 100.0 / 36, 0.001)
    assertEqualsDouble(value(run("cloudapim_events_publish_latency_avg")), 10.0, 0.001)
    assertEquals(value(run("cloudapim_events_publish_latency_max")), 25.0)
    assertEquals(value(run("cloudapim_events_channels_active")), 2.0)
  }

  test("narrowed to a channel, a connection, a workspace") {
    assertEquals(value(run("cloudapim_events_published_total", params = Json.obj("channel" -> "orders"))), 15.0)
    assertEquals(value(run("cloudapim_events_consumed_total", params = Json.obj("connection_ids" -> Json.arr("c2")))), 3.0)
    assertEquals(value(run("cloudapim_events_published_total", filters = period.copy(routeId = Some("route_1")))), 35.0)
    assertEquals(value(run("cloudapim_events_consumed_total", filters = period.copy(routeId = Some("route_1")))), 27.0)
    // an empty list, or a value that is not a plain name, matches nothing
    assertEquals(value(run("cloudapim_events_published_total", params = Json.obj("connection_ids" -> Json.arr()))), 0.0)
    assertEquals(value(run("cloudapim_events_published_total", params = Json.obj("channel" -> "x' OR '1'='1"))), 0.0)
    assertEquals(value(run("cloudapim_events_published_total", filters = period.copy(tenant = Some("elsewhere")))), 0.0)
  }

  test("rankings and series") {
    assertEquals(items(run("cloudapim_events_top_channels")).map(i => ((i \ "key").as[String], (i \ "value").as[Long])), Seq("payments" -> 40L, "orders" -> 22L))
    assertEquals(items(run("cloudapim_events_by_connection")).map(i => (i \ "key").as[String]).toSet, Set("Main kafka", "Cache"))
    val table = items(run("cloudapim_events_channels_table"))
    assertEquals(table.map(i => (i \ "channel").as[String]), Seq("payments", "orders"))
    assertEquals((table(1) \ "refused").as[Long], 1L)
    // the open subscriptions: the most each key reported in a bucket, summed
    val open  = (run("cloudapim_events_subscribers_over_time").data \ "points").as[Seq[JsValue]].map(p => (p \ "value").as[Long])
    assertEquals(open.max, 3L)
    val ts    = (run("cloudapim_events_traffic_over_time").data \ "series").as[Seq[JsValue]]
    assertEquals(ts.map(s => (s \ "name").as[String]), Seq("published", "consumed", "refused"))
    assertEquals(ts.map(s => (s \ "points").as[Seq[JsValue]].map(p => (p \ "value").as[Long]).sum), Seq(35L, 30L, 1L))
  }

  test("broken down by every dimension, over time by any") {
    def rows(by: String) = items(run("cloudapim_events_breakdown", params = Json.obj("by" -> by)))
    assertEquals(rows("type").map(i => ((i \ "key").as[String], (i \ "published").as[Long])), Seq("order.created" -> 10L, "order.paid" -> 5L))
    assertEquals(rows("content_type").map(i => (i \ "key").as[String]).toSet, Set("application/json", "text/plain"))
    assertEquals(rows("access").map(i => (i \ "key").as[String]).toSet, Set("http", "websocket", "webhook"))
    assertEquals(rows("apikey").map(i => ((i \ "key").as[String], (i \ "label").as[String])), Seq("k1" -> "billing"))
    assertEquals(rows("connection").map(i => (i \ "label").as[String]).toSet, Set("Main kafka", "Cache"))
    val hooks = rows("webhook")
    assertEquals(hooks.map(i => ((i \ "label").as[String], (i \ "delivered").as[Long], (i \ "delivery_failed").as[Long])), Seq(("crm", 2L, 1L)))
    assertEquals(rows("channel").map(i => (i \ "key").as[String]), Seq("payments", "orders"))
    // a topic without a name is the default of its connection, and still a row
    assert(rows("topic").exists(i => (i \ "key").as[String] == "webhooks-in"))
    val series = (run("cloudapim_events_series_by", params = Json.obj("by" -> "apikey", "measure" -> "published")).data \ "series").as[Seq[JsValue]]
    assertEquals(series.map(s => (s \ "name").as[String]), Seq("billing"))
    assertEquals(value(run("cloudapim_events_published_total", params = Json.obj("type" -> "order.paid"))), 5.0)
    assertEquals(value(run("cloudapim_events_published_total", params = Json.obj("access" -> "http"))), 10.0)
    assertEquals(value(run("cloudapim_events_webhook_delivered_total")), 2.0)
    assertEquals(value(run("cloudapim_events_webhook_failed_total")), 1.0)
  }

  test("the calls of the channels: totals, errors, over time, by status, by api key, narrowed to channels") {
    assertEquals(value(run("cloudapim_events_calls_total")), 3.0)
    assertEquals(value(run("cloudapim_events_calls_errors_total")), 1.0)
    assertEquals(value(run("cloudapim_events_calls_total", params = Json.obj("channels" -> "payments"))), 1.0)
    assertEquals(items(run("cloudapim_events_calls_by_status")).map(i => (i \ "key").as[String]).toSet, Set("200", "403"))
    val over = (run("cloudapim_events_calls_over_time").data \ "series").as[Seq[JsValue]]
    assertEquals(over.map(s => (s \ "points").as[Seq[JsValue]].map(p => (p \ "value").as[Long]).sum), Seq(3L, 1L))
  }

  test("the consumers: narrowed to an api key, ranked by api key") {
    assertEquals(value(run("cloudapim_events_published_total", filters = period.copy(apikeyId = Some("k1")))), 10.0)
    assertEquals(value(run("cloudapim_events_consumed_total", filters = period.copy(apikeyId = Some("k1")))), 7.0)
    assertEquals(value(run("cloudapim_events_published_total", filters = period.copy(apikeyId = Some("nobody")))), 0.0)
    assertEquals(items(run("cloudapim_events_top_apikeys")).map(i => ((i \ "key").as[String], (i \ "label").as[String], (i \ "value").as[Long])), Seq(("k1", "billing", 17L)))
  }

  test("a table created before the api keys were counted gets their column") {
    val old = s"${settings.schema}.old_traffic"
    exec(s"CREATE TABLE IF NOT EXISTS $old (id TEXT PRIMARY KEY, topic TEXT)")
    val alter = EventBrokersTrafficProjection.indexStatements(settings).head.replace(EventBrokersTrafficProjection.table(settings), old)
    exec(alter)
    exec(alter)
    exec(s"INSERT INTO $old (id, topic, apikey_name) VALUES ('x', 't', 'n')")
  }

  test("the connections: outages and their history") {
    assertEquals(value(run("cloudapim_events_connection_outages_total")), 1.0)
    val changes = items(run("cloudapim_events_connection_changes"))
    assertEquals(changes.map(c => (c \ "state").as[String]).toSet, Set("unavailable", "connected"))
    assert(changes.exists(c => (c \ "error").as[String] == "refused"), changes.toString)
    assertEquals(value(run("cloudapim_events_connection_outages_total", params = Json.obj("connection_ids" -> Json.arr("c2")))), 0.0)
  }

  test("the calls of the events gateways, by channel") {
    val calls = items(run("cloudapim_events_recent_calls"))
    assertEquals(calls.size, 3)
    // why a call was refused, from its gateway event
    assertEquals(calls.map(c => ((c \ "channel").as[String], (c \ "error").as[String])).toSet, Set("orders" -> "—", "payments" -> "the api key cannot publish on 'payments'"))
    assertEquals(items(run("cloudapim_events_recent_calls", params = Json.obj("channel" -> "orders"))).size, 2)
    assertEquals(items(run("cloudapim_events_calls_by_channel")).map(i => ((i \ "key").as[String], (i \ "value").as[Long])), Seq("orders" -> 2L, "payments" -> 1L))
    assertEquals(items(run("cloudapim_events_calls_errors_by_channel")).map(i => (i \ "key").as[String]), Seq("payments"))
  }
}
