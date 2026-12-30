package com.cloud.apim.otoroshi.extensions.eventbrokers.it

import com.cloud.apim.otoroshi.extensions.eventbrokers.*
import org.apache.pekko.util.ByteString
import play.api.libs.json.*

import scala.concurrent.duration.*

/** where the replies of the requests are read, and for how long, against fake brokers (no docker) */
class ReplyListenersSuite extends munit.FunSuite with FakeBrokers {

  override val munitTimeout: Duration = 2.minutes

  import Gateway.{await, eventually, uniq}

  def withListeners(settings: ReplyListenersSettings)(test: (ReplyListeners, ConnectionManager, FakeBroker, String) => Unit): Unit =
    withManager { (manager, broker) =>
      val id        = uniqId()
      val listeners = new ReplyListeners(Gateway.instance.env, manager, settings)
      broker(id).streaming = true
      manager.sync(Seq(connection(id)))
      eventually("connected")(manager.acquire(id).isRight)
      try test(listeners, manager, broker(id), id)
      finally listeners.stop()
    }

  def client(manager: ConnectionManager, id: String): EventBrokerClient = {
    val lease = manager.acquire(id).toOption.get
    lease.release()
    lease.client
  }

  def to(destination: String): JsObject = Json.obj("topic" -> destination)

  def reply(correlationId: String): BrokerMessage =
    BrokerMessage(data = ByteString(Json.stringify(Json.obj("specversion" -> "1.0", "id" -> uniq("reply"), "source" -> "/s", "type" -> "t", "correlationid" -> correlationId))))

  test("one subscription per destination, which gives each request its reply") {
    withListeners(ReplyListenersSettings()) { (listeners, manager, broker, id) =>
      val asked = (1 to 3).map(n => s"r$n" -> listeners.expect(client(manager, id), to("replies"), s"r$n", 10.seconds).toOption.get._2)
      eventually("subscribed")(broker.subscribers.size == 1)
      asked.reverse.foreach((correlation, _) => broker.send(reply(correlation)))
      asked.foreach((correlation, answer) => assertEquals(await(answer).extension("correlationid"), Some(correlation)))
      assertEquals(listeners.count(id), 1)
    }
  }

  test("a destination no request uses is no longer read, one that is waited for is") {
    withListeners(ReplyListenersSettings(idleTimeout = 500.millis)) { (listeners, manager, broker, id) =>
      val (_, unused) = listeners.expect(client(manager, id), to("a"), "a1", 100.millis).toOption.get
      val (_, waited) = listeners.expect(client(manager, id), to("b"), "b1", 20.seconds).toOption.get
      eventually("both subscribed")(broker.subscribers.size == 2)
      intercept[java.util.concurrent.TimeoutException](await(unused))
      eventually("one left")(listeners.count(id) == 1 && broker.subscribers.size == 1)
      Thread.sleep(1000L)
      assertEquals(listeners.count(id), 1)
      broker.send(reply("b1"))
      assertEquals(await(waited).extension("correlationid"), Some("b1"))
      eventually("none left")(listeners.count(id) == 0 && broker.subscribers.isEmpty)
      // the next request reads it again
      listeners.expect(client(manager, id), to("a"), "a2", 5.seconds)
      eventually("subscribed again")(broker.subscribers.size == 1)
    }
  }

  test("no more destinations at once than the settings say: the one not used for the longest leaves its place") {
    withListeners(ReplyListenersSettings(maxListeners = 2)) { (listeners, manager, broker, id) =>
      val from = client(manager, id)
      await(listeners.expect(from, to("a"), "a1", 50.millis).toOption.get._2.failed)
      Thread.sleep(20L)
      await(listeners.expect(from, to("b"), "b1", 50.millis).toOption.get._2.failed)
      // c takes the place of a, and d the one of b
      assert(listeners.expect(from, to("c"), "c1", 20.seconds).isRight)
      assert(listeners.expect(from, to("d"), "d1", 20.seconds).isRight)
      assertEquals(listeners.count(id), 2)
      // both are waited for
      assert(listeners.expect(from, to("e"), "e1", 20.seconds).left.exists(_.contains("2 at most")))
      assert(listeners.expect(from, to("d"), "d2", 20.seconds).isRight)
      eventually("two subscriptions")(broker.subscribers.size == 2)
    }
  }

  test("a connection that changes or goes: its destinations are read with its new client, or no more") {
    withListeners(ReplyListenersSettings(idleTimeout = 1.second)) { (listeners, manager, broker, id) =>
      val before      = client(manager, id)
      val (_, first)  = listeners.expect(before, to("a"), "a1", 20.seconds).toOption.get
      eventually("subscribed")(broker.subscribers.size == 1)
      manager.sync(Seq(connection(id, v(2))))
      eventually("the new settings serving")(client(manager, id) ne before)
      val (_, second) = listeners.expect(client(manager, id), to("a"), "a2", 20.seconds).toOption.get
      // the first one is still waited for
      assertEquals(listeners.count(id), 2)
      eventually("both subscribed")(broker.subscribers.size == 2)
      Seq("a1", "a2").foreach(c => broker.send(reply(c)))
      assertEquals(await(first).extension("correlationid"), Some("a1"))
      assertEquals(await(second).extension("correlationid"), Some("a2"))
      val (_, third)  = listeners.expect(client(manager, id), to("a"), "a3", 20.seconds).toOption.get
      listeners.sync(Set.empty)
      intercept[IllegalStateException](await(third))
      assertEquals(listeners.count(id), 0)
      eventually("nothing subscribed")(broker.subscribers.isEmpty)
    }
  }
}
