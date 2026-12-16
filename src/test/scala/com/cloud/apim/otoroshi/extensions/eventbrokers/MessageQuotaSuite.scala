package com.cloud.apim.otoroshi.extensions.eventbrokers

import com.cloud.apim.otoroshi.extensions.eventbrokers.plugins.MessageQuota
import com.cloud.apim.otoroshi.extensions.eventbrokers.plugins.MessageQuota.{Config, Limits}

// The quotas of an api key of its own: the windows its `event_brokers_quota` metadata names replace the ones of the plugin.
class MessageQuotaSuite extends munit.FunSuite {

  private val plugin = Config(published = Limits(perMinute = 10L, perDay = 100L), consumed = Limits(perDay = 1000L))

  test("the windows of a key are read by direction, whatever separates them; what is not one is ignored") {
    assertEquals(
      MessageQuota.windowsOf("published.per_minute=5,published.per_day=50 consumed.per_month=500"),
      Map(("published", "per_minute") -> 5L, ("published", "per_day") -> 50L, ("consumed", "per_month") -> 500L)
    )
    assertEquals(MessageQuota.windowsOf("CONSUMED.PER_DAY=0"), Map(("consumed", "per_day") -> 0L))
    assertEquals(MessageQuota.windowsOf("per_day=3,refused.per_day=3,published.per_week=3,published.per_day=-1,consumed.per_day=x,published"), Map.empty[(String, String), Long])
    assertEquals(MessageQuota.windowsOf(""), Map.empty[(String, String), Long])
  }

  test("a key without quotas of its own counts against the ones of the plugin") {
    assertEquals(MessageQuota.forKey(plugin, Map.empty), plugin)
    assertEquals(MessageQuota.forKey(plugin, Map("event_brokers_quota" -> "nothing=1")), plugin)
  }

  test("the windows a key names replace those of the plugin, the others stay; 0 lifts a limit") {
    assertEquals(
      MessageQuota.forKey(plugin, Map("event_brokers_quota" -> "published.per_day=1000,consumed.per_minute=5")),
      plugin.copy(published = Limits(perMinute = 10L, perDay = 1000L), consumed = Limits(perMinute = 5L, perDay = 1000L))
    )
    val lifted = MessageQuota.forKey(plugin, Map("event_brokers_quota" -> "published.per_minute=0,published.per_day=0,consumed.per_day=0"))
    assert(lifted.isEmpty)
    // a plugin without quotas, a key with some: they count
    assert(!MessageQuota.forKey(Config.default, Map("event_brokers_quota" -> "consumed.per_day=3")).isEmpty)
  }
}
