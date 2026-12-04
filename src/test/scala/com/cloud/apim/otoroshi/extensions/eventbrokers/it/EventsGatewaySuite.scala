package com.cloud.apim.otoroshi.extensions.eventbrokers.it

import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.http.scaladsl.model.{HttpMethod, HttpMethods, HttpResponse}
import org.apache.pekko.http.scaladsl.model.headers.Host
import org.apache.pekko.http.scaladsl.model.ws.{InvalidUpgradeResponse, Message, WebSocketRequest}
import org.apache.pekko.stream.scaladsl.{Flow, Keep, Sink, Source}
import otoroshi.next.models.{NgPluginInstance, NgPluginInstanceConfig, NgRoute}
import otoroshi.next.plugins.{ApikeyCalls, NgApikeyCallsConfig}
import otoroshi.next.plugins.api.NgPluginHelper
import otoroshi_plugins.com.cloud.apim.otoroshi.extensions.eventbrokers.plugins.*
import com.cloud.apim.otoroshi.extensions.eventbrokers.CloudEvent
import com.cloud.apim.otoroshi.extensions.eventbrokers.analytics.{EventBrokersConnectionsProjection, EventBrokersTrafficProjection}
import play.api.libs.json.*

import scala.concurrent.duration.*

/** the events gateway: the channels of one route, over redis streams (and kafka for request reply) */
class EventsGatewaySuite extends BrokerSuite {

  import Gateway.given

  override def startBroker(): Unit = { Brokers.redis; Brokers.kafka; () }

  lazy val streams: String = Gateway.createConnection("redis", Json.obj("uri" -> Brokers.redisUri, "mode" -> "streams"))
  lazy val kafka: String   = Gateway.createConnection("kafka", Json.obj("bootstrap_servers" -> Json.arr(Brokers.kafka.getBootstrapServers)))

  def channel(name: String, options: JsObject, operations: Seq[String] = Seq("publish", "subscribe"), ref: String = streams, extra: JsObject = Json.obj()): JsObject =
    Json.obj("name" -> name, "ref" -> ref, "options" -> options, "operations" -> operations) ++ extra

  def gateway(channels: Seq[JsObject], before: Seq[NgPluginInstance] = Seq.empty): NgRoute =
    Gateway.createRoute(before :+ NgPluginInstance(plugin = NgPluginHelper.pluginId[EventsGateway], config = NgPluginInstanceConfig(Json.obj("channels" -> channels))))

  /** a stream of its own, read from its first entry */
  def log(): JsObject = Json.obj("stream" -> uniq("stream"), "from" -> "earliest")

  def call(route: NgRoute, method: HttpMethod, path: String, body: String = "", headers: Seq[(String, String)] = Seq.empty): (Int, String, HttpResponse) = {
    val entity = if (body.isEmpty) org.apache.pekko.http.scaladsl.model.HttpEntity.Empty else org.apache.pekko.http.scaladsl.model.HttpEntity(Gateway.contentType("application/json"), org.apache.pekko.util.ByteString(body))
    val res    = await(Gateway.request(route, method, path, headers, entity))
    (res.status.intValue(), await(res.entity.toStrict(10.seconds)).data.utf8String, res)
  }

  def publish(route: NgRoute, name: String, n: Int, run: String, headers: Seq[(String, String)] = Seq.empty): JsValue = {
    val (status, lines) = Gateway.post(route, s"/channels/$name/events", Json.stringify(message(n, run)), headers = headers)
    assertEquals(status, 200, lines.toString)
    assertEquals((lines.head \ "published").asOpt[Boolean], Some(true), lines.toString)
    lines.head
  }

  /** the status a websocket opening gets: 101 when it is upgraded */
  def websocketStatus(route: NgRoute, path: String, headers: Seq[(String, String)] = Seq.empty): Int = {
    val (upgrade, _) = Http().singleWebSocketRequest(
      WebSocketRequest(
        uri = s"ws://127.0.0.1:${Gateway.port}$path",
        extraHeaders = Host(route.frontend.domains.head.domain) +: headers.map((k, v) => org.apache.pekko.http.scaladsl.model.headers.RawHeader(k, v))
      ),
      Flow.fromSinkAndSourceMat(Sink.ignore, Source.maybe[Message])(Keep.left)
    )
    await(upgrade) match {
      case InvalidUpgradeResponse(response, _) => response.status.intValue()
      case _                                   => 101
    }
  }

  test("publishes to a channel, then consumes it as ndjson") {
    val run   = uniq("run")
    val route = gateway(Seq(channel("orders", log())))
    publish(route, "orders", 0, run)
    publish(route, "orders", 1, run)
    val events = await(collect(Gateway.ndjson(route, "/channels/orders/events" + opts("take" -> 2)), take = 2))
    assertEquals(numbers(events), Seq(0, 1))
    assertEquals((events.head \ "source").as[String], s"/otoroshi/routes/${route.id}")
    // counted for the route, as with any other plugin
    val traffic = Gateway.extension.traffic.json
    assert((traffic \ "routes" \ route.id \ "published").as[Long] >= 2, traffic.toString)
  }

  test("server-sent events with Accept: text/event-stream, resumed after Last-Event-ID") {
    val run    = uniq("run")
    val route  = gateway(Seq(channel("orders", log())))
    (0 until 3).foreach(n => publish(route, "orders", n, run))
    val sse    = Seq("Accept" -> "text/event-stream")
    val first  = await(collect(Gateway.sse(route, "/channels/orders/events", sse).filter(_.data.nonEmpty), take = 2))
    assertEquals(first.map(e => (payload(Json.parse(e.data)) \ "n").as[Int]), Seq(0, 1))
    val resumed = await(collect(Gateway.sse(route, "/channels/orders/events", sse :+ ("Last-Event-ID" -> first.last.id.get)).filter(_.data.nonEmpty), take = 1))
    assertEquals(resumed.map(e => (payload(Json.parse(e.data)) \ "n").as[Int]), Seq(2))
  }

  test("lists the channels a caller may use, with what it may do there") {
    val route         = gateway(
      Seq(
        channel("orders", log(), extra = Json.obj("description" -> "Orders")),
        channel("audit", log(), Seq("subscribe")),
        channel("off", log(), extra = Json.obj("enabled" -> false))
      )
    )
    val (status, body, _) = call(route, HttpMethods.GET, "/channels")
    assertEquals(status, 200, body)
    val channels      = (Json.parse(body) \ "channels").as[Seq[JsValue]]
    assertEquals(channels.map(c => (c \ "name").as[String]), Seq("orders", "audit"))
    assertEquals((channels.head \ "operations").as[Seq[String]], Seq("publish", "subscribe"))
    assertEquals((channels.head \ "description").as[String], "Orders")
    assertEquals((channels(1) \ "operations").as[Seq[String]], Seq("subscribe"))
  }

  test("says what is wrong: unknown or disabled channel, operation not offered, method, path, policy") {
    val route = gateway(Seq(channel("orders", log()), channel("audit", log(), Seq("subscribe")), channel("off", log(), extra = Json.obj("enabled" -> false))))
    def status(method: HttpMethod, path: String, body: String = ""): (Int, String) = {
      val (s, b, _) = call(route, method, path, body)
      (s, b)
    }
    assertEquals(status(HttpMethods.GET, "/channels/nope/events")._1, 404)
    assert(status(HttpMethods.GET, "/channels/nope/events")._2.contains("channel_not_found"))
    assertEquals(status(HttpMethods.GET, "/channels/off/events")._1, 404)
    val (_, _, refused) = call(route, HttpMethods.POST, "/channels/audit/events", Json.stringify(message(0, "x")))
    assertEquals(refused.status.intValue(), 405)
    assertEquals(refused.headers.find(_.is("allow")).map(_.value()), Some("GET"))
    assertEquals(status(HttpMethods.DELETE, "/channels/orders/events")._1, 405)
    assertEquals(status(HttpMethods.POST, "/channels/orders/request", "{}")._1, 405)
    assertEquals(status(HttpMethods.POST, "/channels")._1, 405)
    assertEquals(status(HttpMethods.GET, "/somewhere")._1, 404)
    assertEquals(status(HttpMethods.GET, "/channels/orders/ws")._1, 426)
    // the channel fixes its stream: a caller cannot pick another one
    val (policy, why) = status(HttpMethods.GET, "/channels/orders/events" + opts("stream" -> "elsewhere"))
    assertEquals(policy, 400, why)
    assert(why.contains("'stream'"), why)
  }

  test("a call the gateway refuses is in the analytics: its gateway event, an error with its reason") {
    val apikeys   = NgPluginInstance(plugin = NgPluginHelper.pluginId[ApikeyCalls], config = NgPluginInstanceConfig(NgApikeyCallsConfig().json.as[JsObject]))
    val route     = gateway(Seq(channel("orders", log())), before = Seq(apikeys))
    val readerKey = Gateway.createApikey(route, Map("event_brokers_scopes" -> "orders:subscribe"))
    val reader    = Gateway.basicAuth(readerKey)
    val (notFound, body, _) = call(route, HttpMethods.GET, "/channels/nope/events", headers = Seq(reader))
    assertEquals(notFound, 404, body)
    assert(body.contains("channel_not_found"), body)
    assertEquals(call(route, HttpMethods.POST, "/channels/orders/events", Json.stringify(message(0, "x")), Seq(reader))._1, 403)
    // a stream option that is not a number is the call's mistake, not a failure of the gateway
    val (malformed, why, _) = call(route, HttpMethods.GET, "/channels/orders/events" + opts("take" -> "lots"), headers = Seq(reader))
    assertEquals(malformed, 400, why)
    assert(why.contains("take is a number of events, not 'lots'"), why)
    def refused = Gateway.events.toArray.toSeq.collect {
      case e: JsObject if (e \ "@type").asOpt[String].contains("GatewayEvent") && (e \ "@serviceId").asOpt[String].contains(route.id) && (e \ "status").asOpt[Int].exists(_ >= 400) => e
    }
    eventually("the gateway events of the refused calls")(refused.size >= 3)
    val byStatus = refused.map(e => (e \ "status").as[Int] -> e).toMap
    assertEquals(byStatus.keySet, Set(400, 403, 404))
    assert(refused.forall(e => (e \ "err").asOpt[Boolean].contains(true)), refused.toString)
    assertEquals((byStatus(404) \ "gwError").asOpt[String], Some("no channel 'nope'"))
    assertEquals((byStatus(403) \ "gwError").asOpt[String], Some("the api key cannot publish on 'orders'"))
    assertEquals((byStatus(403) \ "identity" \ "identity").asOpt[String], Some(readerKey._1))
  }

  test("api keys narrowed to some channels and operations by their scopes") {
    val apikeys     = NgPluginInstance(plugin = NgPluginHelper.pluginId[ApikeyCalls], config = NgPluginInstanceConfig(NgApikeyCallsConfig().json.as[JsObject]))
    val run         = uniq("run")
    val route       = gateway(Seq(channel("orders", log()), channel("audit", log())), before = Seq(apikeys))
    val readerKey   = Gateway.createApikey(route, Map("event_brokers_scopes" -> "orders:subscribe"))
    val reader      = Gateway.basicAuth(readerKey)
    val everything  = Gateway.basicAuth(Gateway.createApikey(route))
    val nothing     = Gateway.basicAuth(Gateway.createApikey(route, Map("event_brokers_scopes" -> "")))
    // what the reader sees
    val (_, listed, _) = call(route, HttpMethods.GET, "/channels", headers = Seq(reader))
    assertEquals((Json.parse(listed) \ "channels").as[Seq[JsValue]].map(c => ((c \ "name").as[String], (c \ "operations").as[Seq[String]])), Seq("orders" -> Seq("subscribe")))
    val (forbidden, why, _) = call(route, HttpMethods.POST, "/channels/orders/events", Json.stringify(message(0, run)), Seq(reader))
    assertEquals(forbidden, 403, why)
    assertEquals(call(route, HttpMethods.GET, "/channels/audit/events", headers = Seq(reader))._1, 404)
    // a key without scopes does everything, the reader reads what it published
    publish(route, "orders", 7, run, Seq(everything))
    val events = await(collect(Gateway.ndjson(route, "/channels/orders/events" + opts("take" -> 1), Seq(reader)), take = 1))
    assertEquals(numbers(events), Seq(7))
    // the reports count what the reader consumed under its api key
    def keyed = Gateway.events.toArray.toSeq.collect {
      case e: JsObject if (e \ "@type").asOpt[String].contains("EventBrokerTrafficReport") && (e \ "apikey" \ "clientId").asOpt[String].contains(readerKey._1) => e
    }
    eventually("a report of the reader")(keyed.map(r => (r \ "consumed").as[Long]).sum >= 1)
    assertEquals((keyed.head \ "apikey" \ "clientName").asOpt[String], Some(readerKey._1))
    assertEquals(EventBrokersTrafficProjection.toTuple(keyed.head).getValue(9), readerKey._1)
    // empty scopes: nothing
    assertEquals((Json.parse(call(route, HttpMethods.GET, "/channels", headers = Seq(nothing))._2) \ "channels").as[Seq[JsValue]], Seq.empty)
    // without a key, the route says no before the gateway is called
    assert(call(route, HttpMethods.GET, "/channels")._1 >= 400)
    // the AsyncAPI document says what the reader may do, only
    val (_, doc, _) = call(route, HttpMethods.GET, "/asyncapi.json", headers = Seq(reader))
    assertEquals((Json.parse(doc) \ "operations").as[JsObject].keys, Set("orders.subscribe", "orders.websocket.subscribe"))
  }

  test("the scopes of an api key hold on websockets too") {
    val apikeys = NgPluginInstance(plugin = NgPluginHelper.pluginId[ApikeyCalls], config = NgPluginInstanceConfig(NgApikeyCallsConfig().json.as[JsObject]))
    val route   = gateway(Seq(channel("orders", log()), channel("audit", log())), before = Seq(apikeys))
    val reader  = Gateway.basicAuth(Gateway.createApikey(route, Map("event_brokers_scopes" -> "orders:subscribe")))
    assertEquals(websocketStatus(route, "/channels/orders/ws", Seq(reader)), 101)
    assertEquals(websocketStatus(route, "/channels/orders/ws?mode=publish", Seq(reader)), 403)
    assertEquals(websocketStatus(route, "/channels/audit/ws", Seq(reader)), 404)
    assert(websocketStatus(route, "/channels/orders/ws") >= 400)
  }

  test("a websocket publishes what the client sends and sends what the channel delivers") {
    val run     = uniq("run")
    val route   = gateway(Seq(channel("chat", log())))
    val session = Gateway.websocketSession(route, "/channels/chat/ws")
    try {
      session.send(Json.stringify(message(0, run)))
      session.send(Json.stringify(message(1, run)))
      val got = Seq(session.next(), session.next()).flatten.map(Json.parse)
      assertEquals(numbers(got), Seq(0, 1))
    } finally session.close()
  }

  test("a websocket for one side only: mode=publish, mode=subscribe") {
    val run    = uniq("run")
    val route  = gateway(Seq(channel("chat", log()), channel("feed", log(), Seq("subscribe"))))
    val writer = Gateway.websocketSession(route, "/channels/chat/ws?mode=publish")
    try {
      writer.send(Json.stringify(message(3, run)))
      val events = await(collect(Gateway.ndjson(route, "/channels/chat/events" + opts("take" -> 1)), take = 1))
      assertEquals(numbers(events), Seq(3))
      // publishing only: nothing comes back on the socket
      assertEquals(writer.next(1.second), None)
      // and what a websocket publishes is counted, for its channel
      eventually("the websocket publish counted")((Gateway.extension.traffic.json \ "channels" \ s"${route.id}/chat" \ "published").asOpt[Long].exists(_ >= 1))
    } finally writer.close()
    assertEquals(websocketStatus(route, "/channels/feed/ws?mode=publish"), 405)
    assertEquals(websocketStatus(route, "/channels/feed/ws?mode=sideways"), 400)
    assertEquals(websocketStatus(route, "/channels/nope/ws"), 404)
    assertEquals(websocketStatus(route, "/channels/feed/events"), 404)
    assertEquals(websocketStatus(route, "/channels/feed/ws"), 101)
  }

  test("request reply on a channel") {
    val requests  = uniq("requests")
    val replies   = uniq("replies")
    val route     = gateway(Seq(channel("rpc", Json.obj("topic" -> requests, "reply_to" -> replies, "timeout" -> "20000"), Seq("request"), ref = kafka)))
    val consumer  = Gateway.brokerRoute[HttpEventsConsumer](kafka)
    val ingester  = Gateway.brokerRoute[HttpEventsIngester](kafka)
    val responder = Gateway.ndjson(consumer, "/" + opts("topic" -> requests, "from" -> "earliest")).take(1).map { request =>
      val reply = Json.obj(
        "specversion"     -> "1.0",
        "id"              -> uniq("reply"),
        "source"          -> "/responder",
        "type"            -> "reply",
        "correlationid"   -> (request \ "correlationid").as[String],
        "datacontenttype" -> "application/json",
        "data"            -> Json.obj("echo" -> payload(request))
      )
      Gateway.post(ingester, "/" + opts("topic" -> (request \ "replyto").as[String]), Json.stringify(reply), ctype = "application/cloudevents+json")
    }.runWith(Sink.seq)
    val (status, body) = Gateway.post(route, "/channels/rpc/request", Json.stringify(message(5, "rr")))
    assertEquals(status, 200, body.toString)
    assertEquals(body.head \ "echo", JsDefined(message(5, "rr")))
    assertEquals(await(responder).size, 1)
  }

  test("each node reports the traffic of the channels to the analytics, and the projections read the reports") {
    val run   = uniq("run")
    val route = gateway(Seq(channel("orders", log())))
    publish(route, "orders", 0, run)
    publish(route, "orders", 1, run)
    await(collect(Gateway.ndjson(route, "/channels/orders/events" + opts("take" -> 2)), take = 2))
    def reports = Gateway.events.toArray.toSeq.collect { case e: JsObject if (e \ "@type").asOpt[String].contains("EventBrokerTrafficReport") && (e \ "route" \ "id").asOpt[String].contains(route.id) => e }
    eventually("the reports of the route")(reports.map(r => (r \ "published").as[Long]).sum >= 2 && reports.map(r => (r \ "consumed").as[Long]).sum >= 2)
    val report = reports.find(r => (r \ "published").as[Long] > 0).get
    assertEquals((report \ "channel").asOpt[String], Some("orders"))
    assertEquals((report \ "connection" \ "id").asOpt[String], Some(streams))
    assertEquals((report \ "connection" \ "broker").asOpt[String], Some("redis"))
    // the events published over http, with their type and their content type
    assertEquals((report \ "access").asOpt[String], Some("http"))
    assertEquals((report \ "type").asOpt[String], Some(CloudEvent.DefaultType))
    assertEquals((report \ "content_type").asOpt[String], Some("application/json"))
    // and consumed as ndjson
    assert(reports.exists(r => (r \ "access").asOpt[String].contains("ndjson") && (r \ "consumed").as[Long] > 0), reports.toString)
    assertEquals((report \ "route" \ "name").asOpt[String], Some(route.name))
    assert((report \ "topic").asOpt[String].exists(_.startsWith("stream-")), report.toString)
    assert(EventBrokersTrafficProjection.accepts(report))
    assertEquals(EventBrokersTrafficProjection.toTuple(EventBrokersTrafficProjection.strip(report)).getValue(5), route.id)
    // the changes of state of the connections too
    val changes = Gateway.eventsOf(streams).collect { case e: JsObject if EventBrokersConnectionsProjection.accepts(e) => e }
    assert(changes.nonEmpty)
    assertEquals(EventBrokersConnectionsProjection.toTuple(EventBrokersConnectionsProjection.strip(changes.head)).getValue(3), "default")
  }

  test("the AsyncAPI document of the channels") {
    val route          = gateway(Seq(channel("orders", log(), extra = Json.obj("description" -> "Orders")), channel("rpc", log(), Seq("request"))))
    val (status, body, _) = call(route, HttpMethods.GET, "/asyncapi.json")
    assertEquals(status, 200, body)
    val doc            = Json.parse(body)
    assertEquals((doc \ "asyncapi").as[String], "3.0.0")
    assertEquals((doc \ "info" \ "title").as[String], route.name)
    assertEquals((doc \ "servers" \ "http" \ "host").as[String], route.frontend.domains.head.domain)
    assertEquals((doc \ "channels").as[JsObject].keys, Set("orders", "orders_ws", "rpc_request"))
    assertEquals((doc \ "channels" \ "orders" \ "description").as[String], "Orders")
  }
}
