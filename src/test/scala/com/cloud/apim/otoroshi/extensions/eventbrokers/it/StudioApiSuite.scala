package com.cloud.apim.otoroshi.extensions.eventbrokers.it

import otoroshi.next.models.NgRoute
import play.api.libs.json.*
import play.api.libs.ws.DefaultBodyWritables.writeableOf_String
import play.api.libs.ws.DefaultBodyReadables.readableAsString
import play.api.libs.ws.{WSAuthScheme, WSResponse}

import scala.concurrent.duration.*

/** the admin api of Events Studio: what a workspace is made of, from its creation to its deletion */
class StudioApiSuite extends BrokerSuite {

  import Gateway.given

  private given otoroshi.env.Env = Gateway.instance.env

  override def startBroker(): Unit = { Brokers.redis; () }

  val Base = "/api/extensions/cloud-apim/extensions/event-brokers/studio"

  def call(method: String, path: String, body: JsValue = JsNull, auth: (String, String) = ("admin-api-apikey-id", "admin-api-apikey-secret")): WSResponse = {
    val req = Gateway.admin(s"$Base$path").withAuth(auth._1, auth._2, WSAuthScheme.BASIC)
    await(if (body == JsNull) req.execute(method) else req.withMethod(method).withBody(Json.stringify(body)).execute())
  }

  def ok(res: WSResponse, status: Int = 200): JsValue = {
    assertEquals(res.status, status, res.body)
    if (res.body.isEmpty) JsNull else res.json
  }

  def routeOf(wsId: String): NgRoute = {
    eventually(s"the route of $wsId")(Gateway.instance.env.proxyState.route(s"route_events_studio_$wsId").isDefined)
    Gateway.instance.env.proxyState.route(s"route_events_studio_$wsId").get
  }

  /** what a caller sends: the bearer of a key */
  def bearer(key: JsValue): (String, String) = "Authorization" -> s"Bearer ${(key \ "bearer").as[String]}"

  def newWorkspace(): JsValue = ok(call("POST", "/workspaces", Json.obj("name" -> "Shop events", "slug" -> uniq("shop"), "description" -> "orders")), 201)

  test("a workspace is a team and a route with an events gateway, found back by their metadata") {
    val ws     = newWorkspace()
    val id     = (ws \ "id").as[String]
    assertEquals((ws \ "route_id").as[String], s"route_events_studio_$id")
    assert((ws \ "permissions").as[Seq[String]].contains("config:write"), ws.toString)
    assert((ws \ "settings" \ "keys_required").as[Boolean])
    val route  = routeOf(id)
    assertEquals(route.metadata.get("events_studio_workspace"), Some(id))
    assert(route.plugins.slots.exists(_.plugin.endsWith("EventsGateway")), route.json.toString)
    assert(await(Gateway.instance.env.datastores.teamDataStore.findById(s"team_events_studio_$id")).isDefined)
    val listed = ok(call("GET", "/workspaces")).as[Seq[JsValue]]
    assert(listed.exists(w => (w \ "id").as[String] == id))
    // two workspaces never answer on the same domain
    assertEquals(call("POST", "/workspaces", Json.obj("name" -> "again", "slug" -> (ws \ "slug").as[String])).status, 409)
  }

  test("brokers, channels, keys: an event api, called like any caller would") {
    val ws      = newWorkspace()
    val id      = (ws \ "id").as[String]
    val conn    = ok(call("POST", s"/workspaces/$id/connections", Json.obj("name" -> "streams", "broker" -> "redis", "settings" -> Json.obj("uri" -> Brokers.redisUri, "mode" -> "streams"))), 201)
    val cid     = (conn \ "id").as[String]
    assert((conn \ "owned").as[Boolean])
    eventually("the connection connected")(Gateway.connectionState(cid).exists(_.toString.toLowerCase.contains("connected")))
    val stream  = uniq("orders")
    val channel = ok(
      call("POST", s"/workspaces/$id/channels", Json.obj("name" -> "orders", "connection" -> cid, "operations" -> Json.arr("publish", "subscribe"), "options" -> Json.obj("stream" -> stream, "from" -> "earliest"))),
      201
    )
    assert((channel \ "endpoints" \ "events").as[String].endsWith("/channels/orders/events"), channel.toString)
    assertEquals(call("POST", s"/workspaces/$id/channels", Json.obj("name" -> "orders", "connection" -> cid)).status, 409)
    assertEquals(call("POST", s"/workspaces/$id/channels", Json.obj("name" -> "a/b", "connection" -> cid)).status, 400)
    // a key that may only publish
    val key     = ok(call("POST", s"/workspaces/$id/apikeys", Json.obj("name" -> "writer", "scopes" -> Json.arr("orders:publish"))), 201)
    assertEquals((key \ "scopes").as[Seq[String]], Seq("orders:publish"))
    assert((key \ "bearer").as[String].startsWith(s"otoapk_${(key \ "client_id").as[String]}_"), key.toString)
    assertEquals((key \ "client_secret").toOption, None)
    val writer  = bearer(key)
    eventually("the key in the proxy state")(Gateway.instance.env.proxyState.apikey((key \ "client_id").as[String]).isDefined)
    val route   = { eventually("the channel on the route")(routeOf(id).plugins.slots.exists(_.config.raw.toString.contains(stream))); routeOf(id) }
    val (status, lines) = Gateway.post(route, "/channels/orders/events", Json.stringify(message(1, "studio")), headers = Seq(writer))
    assertEquals(status, 200, lines.toString)
    assertEquals((lines.head \ "published").asOpt[Boolean], Some(true), lines.toString)
    assertEquals(await(Gateway.request(route, path = "/channels/orders/events", headers = Seq(writer))).status.intValue(), 403)
    // what the channel holds, without taking it
    val peeked  = ok(call("GET", s"/workspaces/$id/channels/orders/_peek?take=5&within=2000&from=earliest"))
    assertEquals(numbers((peeked \ "events").as[Seq[JsValue]]), Seq(1))
    // a key without scopes reads it
    val reader  = ok(call("POST", s"/workspaces/$id/apikeys", Json.obj("name" -> "reader")), 201)
    assertEquals((reader \ "scopes").toOption, Some(JsNull))
    eventually("the second key in the proxy state")(Gateway.instance.env.proxyState.apikey((reader \ "client_id").as[String]).isDefined)
    val events  = await(collect(Gateway.ndjson(route, "/channels/orders/events" + opts("take" -> 1), Seq(bearer(reader))), take = 1))
    assertEquals(numbers(events), Seq(1))
    // a new secret, and the old one stops working
    val reset   = ok(call("POST", s"/workspaces/$id/apikeys/${(key \ "client_id").as[String]}/_reset-secret"))
    assertNotEquals((reset \ "bearer").as[String], (key \ "bearer").as[String])
    eventually("the old bearer refused")(await(Gateway.request(route, path = "/channels", headers = Seq(writer))).status.intValue() == 401)
    assertEquals(await(Gateway.request(route, path = "/channels", headers = Seq(bearer(reset)))).status.intValue(), 200)
    // the secret is never listed nor read, only revealed
    val listed  = ok(call("GET", s"/workspaces/$id/apikeys")).as[Seq[JsValue]]
    assert(listed.forall(k => (k \ "bearer").toOption.isEmpty && (k \ "client_secret").toOption.isEmpty), listed.toString)
    assertEquals((ok(call("GET", s"/workspaces/$id/apikeys/${(key \ "client_id").as[String]}")) \ "bearer").toOption, None)
    assertEquals((ok(call("GET", s"/workspaces/$id/apikeys/${(key \ "client_id").as[String]}/_reveal")) \ "bearer").as[String], (reset \ "bearer").as[String])
    // the asyncapi document and what this node saw
    assertEquals((ok(call("GET", s"/workspaces/$id/asyncapi")) \ "channels").as[JsObject].keys, Set("orders", "orders_ws"))
    assert((ok(call("GET", s"/workspaces/$id/live")) \ "channels" \ "orders" \ "published").as[Long] >= 1)
    // a broker a channel uses cannot go
    assertEquals(call("DELETE", s"/workspaces/$id/connections/$cid").status, 409)
  }

  test("a shared connection: named by a channel, never changed nor deleted from the workspace") {
    val shared = Gateway.createConnection("redis", Json.obj("uri" -> Brokers.redisUri, "mode" -> "streams"))
    val ws     = newWorkspace()
    val id     = (ws \ "id").as[String]
    val other  = newWorkspace()
    val owned  = ok(call("POST", s"/workspaces/${(other \ "id").as[String]}/connections", Json.obj("name" -> "theirs", "broker" -> "redis", "settings" -> Json.obj("uri" -> Brokers.redisUri))), 201)
    val avail  = ok(call("GET", s"/workspaces/$id/connections/_available")).as[Seq[JsValue]].map(c => (c \ "id").as[String])
    assert(avail.contains(shared), avail.toString)
    // what another workspace owns is not shared
    assert(!avail.contains((owned \ "id").as[String]), avail.toString)
    assertEquals(call("POST", s"/workspaces/$id/channels", Json.obj("name" -> "theirs", "connection" -> (owned \ "id").as[String])).status, 400)
    ok(call("POST", s"/workspaces/$id/channels", Json.obj("name" -> "audit", "connection" -> shared, "operations" -> Json.arr("subscribe"))), 201)
    val listed = ok(call("GET", s"/workspaces/$id/connections")).as[Seq[JsValue]]
    val seen   = listed.find(c => (c \ "id").as[String] == shared).getOrElse(fail(listed.toString))
    assertEquals((seen \ "owned").as[Boolean], false)
    assertEquals((seen \ "settings").toOption, None)
    assertEquals((seen \ "used_by").as[Seq[String]], Seq("audit"))
    assertEquals(call("PUT", s"/workspaces/$id/connections/$shared", Json.obj("name" -> "mine now")).status, 403)
    assertEquals(call("DELETE", s"/workspaces/$id/connections/$shared").status, 403)
    // the workspace goes, the shared connection stays
    ok(call("DELETE", s"/workspaces/$id"), 204)
    assertEquals(Gateway.connectionStatus(shared).status, 200)
  }

  test("webhooks read a channel; a channel a webhook reads cannot go") {
    val ws      = newWorkspace()
    val id      = (ws \ "id").as[String]
    val cid     = (ok(call("POST", s"/workspaces/$id/connections", Json.obj("name" -> "streams", "broker" -> "redis", "settings" -> Json.obj("uri" -> Brokers.redisUri, "mode" -> "streams"))), 201) \ "id").as[String]
    val stream  = uniq("events")
    ok(call("POST", s"/workspaces/$id/channels", Json.obj("name" -> "orders", "connection" -> cid, "options" -> Json.obj("stream" -> stream))), 201)
    val webhook = ok(call("POST", s"/workspaces/$id/webhooks", Json.obj("name" -> "crm", "channel" -> "orders", "enabled" -> false, "endpoint" -> Json.obj("url" -> "https://crm.example.com/hooks"))), 201)
    assertEquals((webhook \ "channel").as[String], "orders")
    assertEquals((webhook \ "connection").as[String], cid)
    assertEquals((webhook \ "subscription" \ "stream").as[String], stream)
    assertEquals(call("DELETE", s"/workspaces/$id/channels/orders").status, 409)
    ok(call("DELETE", s"/workspaces/$id/webhooks/${(webhook \ "id").as[String]}"), 204)
    ok(call("DELETE", s"/workspaces/$id/channels/orders"), 204)
    assertEquals(ok(call("GET", s"/workspaces/$id/channels")).as[Seq[JsValue]], Seq.empty)
  }

  test("the dead letters of a webhook go where its workspace may write, and hold on to their connection") {
    val ws      = newWorkspace()
    val id      = (ws \ "id").as[String]
    val other   = (newWorkspace() \ "id").as[String]
    val redis   = Json.obj("broker" -> "redis", "settings" -> Json.obj("uri" -> Brokers.redisUri, "mode" -> "streams"))
    def connection(of: String, name: String) = (ok(call("POST", s"/workspaces/$of/connections", redis ++ Json.obj("name" -> name)), 201) \ "id").as[String]
    val read    = connection(id, "read")
    val dead    = connection(id, "dead")
    val theirs  = connection(other, "theirs")
    val shared  = Gateway.createConnection("redis", Json.obj("uri" -> Brokers.redisUri, "mode" -> "streams"))
    ok(call("POST", s"/workspaces/$id/channels", Json.obj("name" -> "orders", "connection" -> read, "options" -> Json.obj("stream" -> uniq("events")))), 201)
    def webhook(connection: String) = Json.obj(
      "name"        -> "crm",
      "channel"     -> "orders",
      "enabled"     -> false,
      "endpoint"    -> Json.obj("url" -> "https://crm.example.com/hooks"),
      "dead_letter" -> Json.obj("connection" -> connection, "options" -> Json.obj("stream" -> "dead"))
    )
    val refused = call("POST", s"/workspaces/$id/webhooks", webhook(theirs))
    assertEquals(refused.status, 400, refused.body)
    ok(call("POST", s"/workspaces/$id/webhooks", webhook(shared)), 201)
    val wid     = (ok(call("POST", s"/workspaces/$id/webhooks", webhook(dead)), 201) \ "id").as[String]
    assertEquals(call("PUT", s"/workspaces/$id/webhooks/$wid", webhook(theirs)).status, 400)
    assertEquals(call("DELETE", s"/workspaces/$id/connections/$dead").status, 409)
    ok(call("DELETE", s"/workspaces/$id/webhooks/$wid"), 204)
    ok(call("DELETE", s"/workspaces/$id/connections/$dead"), 204)
  }

  test("settings: keys, cors, ip addresses, on the route") {
    val ws    = newWorkspace()
    val id    = (ws \ "id").as[String]
    val saved = ok(call("PATCH", s"/workspaces/$id", Json.obj("keys_required" -> false, "cors_origin" -> "https://app.example.com", "blocked_ip_addresses" -> Json.arr("10.0.0.1"))))
    assertEquals((saved \ "settings" \ "keys_required").as[Boolean], false)
    assertEquals((saved \ "settings" \ "cors_origin").as[String], "https://app.example.com")
    eventually("the route updated")(!routeOf(id).plugins.slots.find(_.plugin.endsWith("MandatoryConsumerPreset")).exists(_.enabled))
    val route = routeOf(id)
    assert(route.plugins.slots.find(_.plugin.endsWith("Cors")).exists(_.enabled))
    assert(route.plugins.slots.find(_.plugin.endsWith("IpAddressBlockList")).exists(_.enabled))
    // without keys, a caller lists the channels
    assertEquals(await(Gateway.request(route, path = "/channels")).status.intValue(), 200)
  }

  test("analytics: the queries of the extension only, answered once an exporter is active") {
    val id = (newWorkspace() \ "id").as[String]
    assertEquals(call("POST", s"/workspaces/$id/analytics/_query", Json.obj("query" -> "cloudapim_llm_requests_total")).status, 400)
    val res = call("POST", s"/workspaces/$id/analytics/_query", Json.obj("query" -> "cloudapim_events_published_total"))
    assert(Set(412, 503).contains(res.status), s"${res.status} ${res.body}")
  }

  test("deleting a workspace deletes what it owns") {
    val ws  = newWorkspace()
    val id  = (ws \ "id").as[String]
    val cid = (ok(call("POST", s"/workspaces/$id/connections", Json.obj("name" -> "streams", "broker" -> "redis", "settings" -> Json.obj("uri" -> Brokers.redisUri))), 201) \ "id").as[String]
    val kid = (ok(call("POST", s"/workspaces/$id/apikeys", Json.obj("name" -> "k")), 201) \ "client_id").as[String]
    ok(call("DELETE", s"/workspaces/$id"), 204)
    assertEquals(call("GET", s"/workspaces/$id").status, 404)
    assert(await(Gateway.instance.env.datastores.apiKeyDataStore.findById(kid)).isEmpty)
    assert(await(Gateway.instance.env.datastores.teamDataStore.findById(s"team_events_studio_$id")).isEmpty)
    assertEquals(await(Gateway.admin(s"${Gateway.connectionsPath}/$cid").get()).status, 404)
  }

  test("the page of the studio needs a backoffice session, its assets are served, its manifest is not") {
    def get(path: String): WSResponse =
      await(Gateway.ws.url(s"http://127.0.0.1:${Gateway.port}$path").withHttpHeaders("Host" -> "otoroshi.oto.tools").withFollowRedirects(false).get())
    val page = get("/extensions/cloud-apim/events-studio")
    assert(page.status >= 300 && page.status <= 401, s"${page.status} ${page.body[String].take(200)}")
    assertEquals(get("/extensions/assets/cloud-apim/extensions/event-brokers/studio/manifest.json").status, 404)
    assertEquals(get("/extensions/assets/cloud-apim/extensions/event-brokers/studio/../reference.conf").status, 404)
    // the front is built before the tests in the ci, not always on a laptop
    Option(getClass.getClassLoader.getResourceAsStream("cloudapim/extensions/event-brokers/studio/manifest.json")).foreach { stream =>
      val manifest = Json.parse(stream)
      val script   = (manifest \ "src/main.jsx" \ "file").as[String]
      val res      = get(s"/extensions/assets/cloud-apim/extensions/event-brokers/studio/$script")
      assertEquals(res.status, 200)
      assert(res.contentType.startsWith("application/javascript"), res.contentType)
    }
  }

  test("a caller sees and changes only the workspaces its rights cover") {
    val id   = (newWorkspace() \ "id").as[String]
    val auth = Gateway.createAdminApikey(Json.obj("tenant" -> "default:rw", "teams" -> Json.arr("somebody-else:rw")))
    val seen = ok(call("GET", "/workspaces", auth = auth)).as[Seq[JsValue]]
    assert(!seen.exists(w => (w \ "id").as[String] == id), seen.toString)
    assertEquals(call("GET", s"/workspaces/$id", auth = auth).status, 404)
    assertEquals(call("PATCH", s"/workspaces/$id", Json.obj("name" -> "taken"), auth = auth).status, 404)
    assertEquals(call("DELETE", s"/workspaces/$id", auth = auth).status, 404)
  }
}
