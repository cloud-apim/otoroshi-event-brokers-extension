package com.cloud.apim.otoroshi.extensions.eventbrokers.it

import com.cloud.apim.otoroshi.extensions.eventbrokers.{PublishResult, TrafficScope}
import otoroshi_plugins.com.cloud.apim.otoroshi.extensions.eventbrokers.plugins.HttpEventsConsumer
import play.api.libs.json.*
import play.api.libs.ws.DefaultBodyWritables.writeableOf_String
import play.api.libs.ws.{WSAuthScheme, WSResponse}

import scala.concurrent.Future
import scala.concurrent.duration.*

/** what the admin api routes of the extension answer to a caller, by its rights, and what a route may use, by its tenant (no docker) */
class AdminRightsSuite extends munit.FunSuite {

  override val munitTimeout: Duration = 2.minutes

  private lazy val created: Int = Gateway.connectionsCreated

  override def beforeAll(): Unit = { created; () }
  override def afterAll(): Unit  = Gateway.deleteConnectionsFrom(created)

  import Gateway.{await, eventually}

  val Base = "/api/extensions/cloud-apim/event-brokers"

  /** a connection to nothing: known, never connected */
  def connection(tenant: String = "default"): String =
    Gateway.createConnection("redis", Json.obj("uri" -> "redis://127.0.0.1:1"), waitConnected = false, tenant = tenant)

  def get(path: String, auth: (String, String)): WSResponse = await(Gateway.admin(s"$Base$path").withAuth(auth._1, auth._2, WSAuthScheme.BASIC).get())
  def post(path: String, auth: (String, String)): WSResponse =
    await(Gateway.admin(s"$Base$path").withAuth(auth._1, auth._2, WSAuthScheme.BASIC).post(Json.stringify(Json.obj("n" -> 1))))

  def ids(res: WSResponse, key: String): Seq[String] = (res.json \ key).as[Seq[JsValue]].map(c => (c \ "id").as[String])

  lazy val everything = ("admin-api-apikey-id", "admin-api-apikey-secret")
  lazy val elsewhere  = Gateway.createAdminApikey(Json.obj("tenant" -> "default:rw", "teams" -> Json.arr("somebody-else:rw")))
  lazy val team       = Gateway.createAdminApikey(Json.obj("tenant" -> "default:rw", "teams" -> Json.arr("default:rw")))
  lazy val reader     = Gateway.createAdminApikey(Json.obj("tenant" -> "default:r", "teams" -> Json.arr("default:r")))

  test("a connection is there for who may read it, and publishes for who may write it") {
    val id = connection()
    Seq("_status", "_lag?group=g", "_peek").foreach { path =>
      assertEquals(get(s"/connections/$id/$path", elsewhere).status, 404, path)
      // as an unknown one
      assertEquals(get(s"/connections/$id/$path", elsewhere).json, Json.parse(get("/connections/nope/" + path, elsewhere).body.replace("nope", id)), path)
    }
    assertEquals(post(s"/connections/$id/_publish", elsewhere).status, 404)
    assertEquals(post(s"/connections/$id/_publish", reader).status, 403)
    // not connected: they got through
    assertEquals(post(s"/connections/$id/_publish", team).status, 503)
    Seq(everything, team, reader).foreach { auth =>
      assertEquals(get(s"/connections/$id/_status", auth).status, 200)
      assertEquals(get(s"/connections/$id/_peek", auth).status, 503)
    }
    assert(!ids(get("/connections/_status", elsewhere), "connections").contains(id))
    Seq(everything, team, reader).foreach(auth => assert(ids(get("/connections/_status", auth), "connections").contains(id)))
  }

  test("a webhook is there for who may read it") {
    val id = Gateway.createWebhook(Json.obj("connection" -> connection(), "endpoint" -> Json.obj("url" -> "http://127.0.0.1:9/")))
    try {
      eventually("delivered by this node")(get(s"/webhooks/$id/_status", everything).status == 200)
      assertEquals(get(s"/webhooks/$id/_status", elsewhere).status, 404)
      assertEquals(get(s"/webhooks/$id/_status", team).status, 200)
      assert(!ids(get("/webhooks/_status", elsewhere), "webhooks").contains(id))
      Seq(everything, team).foreach(auth => assert(ids(get("/webhooks/_status", auth), "webhooks").contains(id)))
    } finally Gateway.deleteWebhook(id)
  }

  test("the traffic is the one of what the caller may read") {
    val id      = connection()
    val route   = Gateway.brokerRoute[HttpEventsConsumer](id)
    val traffic = Gateway.extension.traffic
    val client  = new FakeClient(Gateway.extension.states.connection(id).get, new FakeBroker)
    // a route that was deleted still has its counters
    Seq(route.id, "route-gone").foreach { r =>
      await(traffic.publishing(client, TrafficScope(route = Some(r), channel = Some("orders")))(Future.successful(Seq(PublishResult.done)))(using Gateway.ec))
    }
    def seen(auth: (String, String)) = {
      val json = get("/_traffic", auth).json
      Seq("connections" -> id, "routes" -> route.id, "channels" -> s"${route.id}/orders", "routes" -> "route-gone").map((kind, key) => (json \ kind \ key).isDefined)
    }
    eventually("counted")(seen(everything) == Seq(true, true, true, true))
    assertEquals(seen(team), Seq(true, true, true, false))
    assertEquals(seen(elsewhere), Seq(false, false, false, false))
  }

  test("a route uses the connections of its tenant, and the ones of every tenant") {
    def call(id: String) = {
      val res = await(Gateway.request(Gateway.brokerRoute[HttpEventsConsumer](id)))
      (res.status.intValue(), await(res.entity.toStrict(10.seconds)(using Gateway.mat)).data.utf8String)
    }
    // not connected: they may be used
    assertEquals(call(connection())._1, 503)
    assertEquals(call(connection("*"))._1, 503)
    val (status, body) = call(connection("elsewhere"))
    assertEquals(status, 500, body)
    assert(body.contains("connection_not_allowed"), body)
  }
}
