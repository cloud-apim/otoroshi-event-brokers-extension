package com.cloud.apim.otoroshi.extensions.eventbrokers

import com.cloud.apim.otoroshi.extensions.eventbrokers.plugins.{CallOptions, EventBrokerPluginConfig}
import play.api.libs.json.*

class PluginConfigSuite extends munit.FunSuite {

  test("defaults when the config is empty") {
    val config = EventBrokerPluginConfig.format.reads(Json.obj()).get
    assertEquals(config, EventBrokerPluginConfig.default)
  }

  test("reads the connection ref and the include flags") {
    val config = EventBrokerPluginConfig.format.reads(Json.obj("ref" -> "c1", "include_headers" -> false, "include_query" -> false)).get
    assertEquals(config.ref, "c1")
    assertEquals(config.includeHeaders, false)
    assertEquals(config.includeQuery, false)
  }

  test("the options of the route survive a write and a read") {
    val config = EventBrokerPluginConfig("c1", Map("topic" -> "t"), allowedOverrides = Seq("take", "topic"), allowedTopics = Seq("orders-*"))
    assertEquals(EventBrokerPluginConfig.format.reads(config.json).get, config)
  }

  test("what the previous versions wrote is still read") {
    assertEquals(EventBrokerPluginConfig.format.reads(Json.obj("ref" -> "c1", "config" -> Json.obj("topic" -> "t"))).get.options, Map("topic" -> "t"))
    assertEquals(EventBrokerPluginConfig.format.reads(Json.obj("ref" -> "c1", "local_config" -> Json.obj("topic" -> "t"))).get.options, Map("topic" -> "t"))
  }

  test("by default the caller may only shape its own response") {
    val config = EventBrokerPluginConfig.default
    assertEquals(CallOptions.check(config, Map("take" -> "1", "format" -> "raw", "drop" -> "2", "duration" -> "3", "heartbeat" -> "4")), None)
    assertEquals(CallOptions.check(config, Map("topic" -> "t")), Some("the caller cannot set 'topic'"))
    assertEquals(CallOptions.check(config, Map("group" -> "g", "from" -> "earliest")), Some("the caller cannot set 'from', 'group'"))
  }

  test("the options shaping the stream are whole numbers: anything else is the call's mistake") {
    assertEquals(CallOptions.malformed(Map("take" -> "10", "drop" -> " 2 ", "duration" -> "3000", "format" -> "raw")), None)
    assertEquals(CallOptions.malformed(Map("take" -> "lots")), Some("take is a number of events, not 'lots'"))
    assertEquals(CallOptions.malformed(Map("duration" -> "3s")), Some("duration is a number of milliseconds, not '3s'"))
    assertEquals(CallOptions.malformed(Map("drop" -> "-1")), Some("drop is a number of events, not '-1'"))
  }

  test("what the route allows, the caller may set; * allows everything") {
    assertEquals(CallOptions.check(EventBrokerPluginConfig("c1", allowedOverrides = Seq("topic")), Map("topic" -> "t")), None)
    assertEquals(CallOptions.check(EventBrokerPluginConfig("c1", allowedOverrides = Seq("*")), Map("group" -> "g", "offset_from" -> "3")), None)
  }

  test("the topics a caller names must match the patterns of the route") {
    val config = EventBrokerPluginConfig("c1", allowedOverrides = Seq("*"), allowedTopics = Seq("orders-*", "invoices"))
    assertEquals(CallOptions.check(config, Map("topic" -> "orders-eu")), None)
    assertEquals(CallOptions.check(config, Map("queue" -> "invoices")), None)
    assertEquals(CallOptions.check(config, Map("topic" -> "secrets")), Some("the caller cannot use 'secrets'"))
    assertEquals(CallOptions.check(config, Map("topics" -> "orders-eu, payroll")), Some("the caller cannot use 'payroll'"))
    // a pattern is a glob, nothing else: regex characters are plain characters
    assert(!CallOptions.topicAllowed(EventBrokerPluginConfig("c1", allowedTopics = Seq("a.b")), "axb"))
  }

  test("the exchanges, the routing keys and the reply destinations are held to the same patterns") {
    val config = EventBrokerPluginConfig("c1", allowedOverrides = Seq("*"), allowedTopics = Seq("orders-*", "orders.*"))
    assertEquals(CallOptions.check(config, Map("exchange" -> "orders-x", "routing_key" -> "orders.created")), None)
    assertEquals(CallOptions.check(config, Map("exchange" -> "payroll", "routing_key" -> "orders.created")), Some("the caller cannot use 'payroll'"))
    assertEquals(CallOptions.check(config, Map("routing_key" -> "payroll")), Some("the caller cannot use 'payroll'"))
    // a routing key is a name, commas included; the default exchange has none
    assertEquals(CallOptions.check(config, Map("routing_key" -> "orders.a,payroll")), None)
    assertEquals(CallOptions.check(config, Map("routing_key" -> "payroll,orders.a")), Some("the caller cannot use 'payroll,orders.a'"))
    assertEquals(CallOptions.check(config, Map("exchange" -> "", "routing_key" -> "orders.a")), None)
    assertEquals(CallOptions.check(config, Map("reply_to" -> "orders-replies")), None)
    assertEquals(CallOptions.check(config, Map("reply_to" -> "payroll")), Some("the caller cannot use 'payroll'"))
    assertEquals(CallOptions.check(config, Map("response_topic" -> "payroll")), Some("the caller cannot use 'payroll'"))
    // no pattern, no limit
    assertEquals(CallOptions.check(config.copy(allowedTopics = Seq.empty), Map("exchange" -> "payroll", "reply_to" -> "payroll")), None)
  }

  test("what the reply options of a caller name is held to the same patterns") {
    val config = EventBrokerPluginConfig("c1", allowedOverrides = Seq("reply_options"), allowedTopics = Seq("orders-*"))
    def check(options: String) = CallOptions.check(config, Map("reply_options" -> options))
    assertEquals(check("""{"topic": "orders-replies", "group": "g"}"""), None)
    assertEquals(check("""{"queue": "payroll"}"""), Some("the caller cannot use 'payroll'"))
    assertEquals(check("""{"exchange": "orders-x", "routing_key": "payroll"}"""), Some("the caller cannot use 'payroll'"))
    assertEquals(check("""{"topic": 12}"""), Some("the caller cannot use '12'"))
    assertEquals(check("{}"), Some("reply_options must say where the replies are"))
    assertEquals(check("orders-replies"), Some("reply_options is a json object"))
    assertEquals(CallOptions.check(config.copy(allowedTopics = Seq.empty), Map("reply_options" -> "{}")), None)
  }
}
