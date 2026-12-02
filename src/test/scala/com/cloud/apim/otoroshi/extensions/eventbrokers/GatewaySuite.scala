package com.cloud.apim.otoroshi.extensions.eventbrokers

import com.cloud.apim.otoroshi.extensions.eventbrokers.plugins.*
import otoroshi.next.models.NgRoute
import play.api.libs.json.*

/** the events gateway without a broker: its configuration, the scopes of the keys, its paths, its AsyncAPI document */
class GatewaySuite extends munit.FunSuite {

  val orders = GatewayChannel(
    name = "orders",
    description = "Orders, as they are placed",
    operations = Seq(ChannelOperation.Publish, ChannelOperation.Subscribe),
    binding = EventBrokerPluginConfig("c1", Map("topic" -> "orders.v1"), allowedTopics = Seq("orders.*"))
  )

  test("a channel is the config of a connection plugin, with a name and its operations") {
    val json = Json.obj(
      "channels" -> Json.arr(
        Json.obj(
          "name"       -> "orders",
          "operations" -> Json.arr("publish", "request"),
          "ref"        -> "c1",
          "options"    -> Json.obj("topic" -> "orders.v1")
        )
      )
    )
    val config = EventsGatewayConfig.format.reads(json).get
    assertEquals(config.channels.size, 1)
    val channel = config.channels.head
    assertEquals(channel.operations, Seq(ChannelOperation.Publish, ChannelOperation.Request))
    assertEquals(channel.binding.ref, "c1")
    assertEquals(channel.binding.options, Map("topic" -> "orders.v1"))
    assertEquals(channel.binding.allowedOverrides, EventBrokerPluginConfig.defaultOverrides)
    assert(channel.enabled)
  }

  test("a channel survives a write and a read") {
    val config = EventsGatewayConfig(Seq(orders, GatewayChannel("audit", enabled = false, operations = Seq(ChannelOperation.Subscribe), binding = EventBrokerPluginConfig("c2"))))
    assertEquals(EventsGatewayConfig.format.reads(config.json).get, config)
  }

  test("lenient: unknown operations are dropped, a channel without operations offers publish and subscribe") {
    val config = EventsGatewayConfig.format.reads(Json.obj("channels" -> Json.arr(Json.obj("name" -> "a", "operations" -> Json.arr("publish", "nope")), Json.obj("name" -> "b")))).get
    assertEquals(config.channels.map(_.operations), Seq(Seq(ChannelOperation.Publish), ChannelOperation.defaults))
    assertEquals(EventsGatewayConfig.format.reads(Json.obj()).get, EventsGatewayConfig.default)
  }

  test("a call names the first enabled channel of that name") {
    val config = EventsGatewayConfig(Seq(orders.copy(enabled = false, description = "off"), orders, orders.copy(description = "second")))
    assertEquals(config.channel("orders").map(_.description), Some(orders.description))
    assertEquals(config.channel("nope"), None)
  }

  test("channel names are path segments") {
    assert(GatewayChannel.validName("orders.v1_eu-west~2"))
    assert(!GatewayChannel.validName(""))
    assert(!GatewayChannel.validName("a/b"))
    assert(!GatewayChannel.validName("-orders"))
    assert(!GatewayChannel.validName("a b"))
  }

  test("scopes: a channel and an operation, globs, a channel alone, nothing said is everything") {
    val scopes = Some(Scopes.parse("orders:publish, payments:*  *:subscribe eu-*:request audit"))
    assert(Scopes.allows(scopes, "orders", ChannelOperation.Publish))
    assert(Scopes.allows(scopes, "orders", ChannelOperation.Subscribe))
    assert(!Scopes.allows(scopes, "orders", ChannelOperation.Request))
    assert(Scopes.allows(scopes, "payments", ChannelOperation.Request))
    assert(Scopes.allows(scopes, "eu-orders", ChannelOperation.Request))
    assert(!Scopes.allows(scopes, "us-orders", ChannelOperation.Request))
    assert(Scopes.allows(scopes, "audit", ChannelOperation.Publish))
    assert(Scopes.allows(None, "anything", ChannelOperation.Publish))
    assert(!Scopes.allows(Some(Scopes.parse("")), "orders", ChannelOperation.Subscribe))
  }

  test("what a caller may do on a channel: what it offers, narrowed by the scopes") {
    assertEquals(Scopes.operations(None, orders), Seq(ChannelOperation.Publish, ChannelOperation.Subscribe))
    assertEquals(Scopes.operations(Some(Scopes.parse("orders:subscribe orders:request")), orders), Seq(ChannelOperation.Subscribe))
    assertEquals(Scopes.operations(None, orders.copy(enabled = false)), Seq.empty)
  }

  test("the endpoints are read from the end of the path, whatever prefix the route serves them under") {
    assertEquals(GatewayEndpoint.of("/channels"), GatewayEndpoint.Channels)
    assertEquals(GatewayEndpoint.of("/acme/v1/channels/"), GatewayEndpoint.Channels)
    assertEquals(GatewayEndpoint.of("/channels/orders/events"), GatewayEndpoint.Events("orders"))
    assertEquals(GatewayEndpoint.of("/acme/channels/orders.v1/ws"), GatewayEndpoint.Websocket("orders.v1"))
    assertEquals(GatewayEndpoint.of("/channels/rpc/request/"), GatewayEndpoint.Request("rpc"))
    assertEquals(GatewayEndpoint.of("/channels/a%7Eb/events"), GatewayEndpoint.Events("a~b"))
    assertEquals(GatewayEndpoint.of("/acme/asyncapi.json"), GatewayEndpoint.AsyncApi)
    assertEquals(GatewayEndpoint.of("/"), GatewayEndpoint.Unknown)
    assertEquals(GatewayEndpoint.of("/channels/orders"), GatewayEndpoint.Unknown)
    assertEquals(GatewayEndpoint.of("/channels/orders/events/more"), GatewayEndpoint.Unknown)
    assertEquals(GatewayEndpoint.prefixOf("/acme/v1/asyncapi.json"), "/acme/v1")
    assertEquals(GatewayEndpoint.prefixOf("/asyncapi.json"), "")
  }

  test("the AsyncAPI document: a channel per endpoint, an operation per thing the caller may do") {
    val route = NgRoute.empty.copy(name = "Shop events", description = "What the shop says")
    val rpc   = GatewayChannel("rpc", operations = Seq(ChannelOperation.Request), binding = EventBrokerPluginConfig("c1"))
    val doc   = GatewayAsyncApi.document(route, "shop.oto.tools", secured = true, prefix = "/v1", Seq(orders -> Seq(ChannelOperation.Subscribe), rpc -> Seq(ChannelOperation.Request), orders.copy(name = "hidden") -> Seq.empty))
    assertEquals((doc \ "asyncapi").as[String], "3.0.0")
    assertEquals((doc \ "info" \ "title").as[String], "Shop events")
    assertEquals((doc \ "info" \ "description").as[String], "What the shop says")
    assertEquals((doc \ "servers" \ "http" \ "protocol").as[String], "https")
    assertEquals((doc \ "servers" \ "websocket" \ "protocol").as[String], "wss")
    assertEquals((doc \ "servers" \ "http" \ "host").as[String], "shop.oto.tools")
    assertEquals((doc \ "servers" \ "http" \ "pathname").as[String], "/v1")
    assertEquals((doc \ "channels").as[JsObject].keys, Set("orders", "orders_ws", "rpc_request"))
    assertEquals((doc \ "channels" \ "orders" \ "address").as[String], "/channels/orders/events")
    assertEquals((doc \ "channels" \ "orders" \ "description").as[String], orders.description)
    assertEquals((doc \ "operations").as[JsObject].keys, Set("orders.subscribe", "orders.websocket.subscribe", "rpc.request"))
    assertEquals((doc \ "operations" \ "orders.subscribe" \ "action").as[String], "send")
    assertEquals((doc \ "operations" \ "rpc.request" \ "action").as[String], "receive")
    assertEquals((doc \ "operations" \ "rpc.request" \ "reply" \ "channel" \ "$ref").as[String], "#/channels/rpc_request")
    // every reference points somewhere
    val refs = "\"\\$ref\":\"#/([^\"]+)\"".r.findAllMatchIn(Json.stringify(doc)).map(_.group(1)).toSeq
    assert(refs.nonEmpty)
    refs.foreach { ref =>
      val target = ref.split("/").foldLeft(doc: JsValue)((js, key) => (js \ key).getOrElse(fail(s"$ref does not resolve")))
      assert(target.isInstanceOf[JsObject], ref)
    }
  }

  test("the AsyncAPI document of a gateway served at the root has no pathname") {
    val doc = GatewayAsyncApi.document(NgRoute.empty, "h", secured = false, prefix = "", Seq(orders -> ChannelOperation.defaults))
    assertEquals((doc \ "servers" \ "http" \ "pathname").toOption, None)
    assertEquals((doc \ "servers" \ "http" \ "protocol").as[String], "http")
    assertEquals((doc \ "operations").as[JsObject].keys, Set("orders.publish", "orders.subscribe", "orders.websocket.publish", "orders.websocket.subscribe"))
  }
}
