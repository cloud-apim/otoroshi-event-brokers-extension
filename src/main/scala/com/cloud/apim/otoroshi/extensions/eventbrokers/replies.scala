package com.cloud.apim.otoroshi.extensions.eventbrokers

import com.cloud.apim.otoroshi.extensions.eventbrokers.plugins.PluginUtils
import org.apache.pekko.actor.Cancellable
import org.apache.pekko.stream.scaladsl.{Keep, RestartSource, Sink, Source}
import org.apache.pekko.stream.{KillSwitches, Materializer, RestartSettings, UniqueKillSwitch}
import otoroshi.env.Env
import play.api.Configuration
import play.api.libs.json.*

import java.util.concurrent.atomic.AtomicBoolean
import scala.collection.concurrent.TrieMap
import scala.collection.mutable
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Try}

/**
 * Request-reply over a broker: a request goes out with the `correlationid` and `replyto` extensions
 * (and, where the broker has them, its own fields: the amqp `reply_to` and `correlation_id`, the mqtt 5
 * response topic); the service answering publishes an event with the same `correlationid` where
 * `replyto` says. Every node reads the replies (a subscription of its own, no group: each one gets
 * them all) and keeps those of the requests it sent.
 */
final class ReplyListener private[eventbrokers] (val connection: String, options: JsObject, env: Env, connections: ConnectionManager) {

  private val logger                 = play.api.Logger("cloud-apim-event-brokers-replies")
  private given ec: ExecutionContext = env.otoroshiExecutionContext
  private given Env                  = env

  private val pending = new TrieMap[String, Promise[CloudEvent]]()
  private val ready   = Promise[Unit]()
  private val stopped = new AtomicBoolean(false)
  /** where the replies are read from, on the brokers that can start from a date: since the listener is there, or since its subscription stopped */
  @volatile private var since                              = System.currentTimeMillis()
  /** the client the replies are read with, once there is one */
  @volatile private var reading: Option[EventBrokerClient] = None
  @volatile private var usedAt                             = System.currentTimeMillis()

  /** when a request last used it */
  def lastUsed: Long = usedAt

  /** whether no request waits for its reply */
  def isIdle: Boolean = pending.isEmpty

  /** false once its connection got another client: the replies to what goes out with that one may be elsewhere */
  def reads(client: EventBrokerClient): Boolean = reading.forall(_ eq client)

  private def correlation(received: ReceivedEvent, event: CloudEvent): Option[String] =
    event.extension("correlationid").orElse(received.message.metadata.get("correlation_id"))

  private def subscription(): Future[Source[Unit, ?]] =
    connections.acquire(connection) match {
      case Left(why)    => Future.failed(new IllegalStateException(why.message))
      case Right(lease) =>
        val client = lease.client
        reading = Some(client)
        // a broker that can start from a date misses nothing: not what comes while it subscribes, not what
        // came while it could not (a reply topic that does not exist yet, a broker away)
        val start  = if (ReplyListener.fromDate(client)) Json.obj("from_timestamp" -> since.toString) else Json.obj()
        PluginUtils.subscriptionSpec(start ++ options ++ Json.obj("delivery" -> "at-most-once")) match {
          case Left(why)   =>
            lease.release()
            Future.failed(new IllegalArgumentException(why))
          case Right(spec) =>
            Future
              .fromTry(Try(client.subscribe(spec)))
              .flatten
              .map { events =>
                // stopped while it was subscribing: nothing runs this source any more
                if (stopped.get()) {
                  events.runWith(Sink.cancelled)(using env.otoroshiMaterializer)
                  throw new IllegalStateException("stopped")
                }
                ready.trySuccess(())
                lease
                  .releasing(Traffic.of(env).map(_.watch(client, TrafficScope.access("request"))(events)).getOrElse(events).map { received =>
                    val event = CloudEventBindings.fromMessage(received.message, client.config.kind)
                    correlation(received, event).flatMap(pending.remove).foreach(_.trySuccess(event))
                  })
                  .watchTermination() { (mat, done) =>
                    // the next subscription goes on from about here
                    done.onComplete(_ => since = System.currentTimeMillis() - 1000L)
                    mat
                  }
              }
              .andThen { case Failure(_) => lease.release() }
        }
    }

  private val switch: UniqueKillSwitch = {
    given Materializer = env.otoroshiMaterializer
    RestartSource
      .withBackoff(RestartSettings(500.millis, 10.seconds, 0.2)) { () =>
        Source.futureSource(subscription().andThen { case Failure(e) if !stopped.get() => logger.warn(s"could not read the replies of '$connection': ${ConnectionManager.describe(e)}") })
      }
      .viaMat(KillSwitches.single)(Keep.right)
      .to(Sink.ignore)
      .run()
  }

  /**
   * once the replies are read, or `atMost`: on a broker that cannot start from a date, a request sent
   * before could have its reply lost
   */
  def whenReady(atMost: FiniteDuration): Future[Unit] =
    Future.firstCompletedOf(Seq(ready.future, org.apache.pekko.pattern.after(atMost)(Future.unit)(using env.otoroshiActorSystem)))

  /** what to wait for a reply with: completed by the reply, failed after `timeout` */
  def expect(correlationId: String, timeout: FiniteDuration): Future[CloudEvent] = {
    val promise = Promise[CloudEvent]()
    usedAt = System.currentTimeMillis()
    pending.put(correlationId, promise)
    val timer   = env.otoroshiScheduler.scheduleOnce(timeout) {
      pending.remove(correlationId)
      promise.tryFailure(new java.util.concurrent.TimeoutException(s"no reply within ${timeout.toMillis} ms"))
      ()
    }
    // it may have been stopped meanwhile
    if (stopped.get()) fail()
    promise.future.andThen { case _ =>
      usedAt = System.currentTimeMillis()
      timer.cancel()
    }
  }

  def forget(correlationId: String): Unit = pending.remove(correlationId)

  private def fail(): Unit = pending.keys.foreach(id => pending.remove(id).foreach(_.tryFailure(new IllegalStateException("the replies are no longer read"))))

  def stop(): Unit = if (stopped.compareAndSet(false, true)) {
    switch.shutdown()
    fail()
  }
}

object ReplyListener {
  /** whether the replies can be read from a date: not on rabbitmq, where only a stream replays */
  def fromDate(client: EventBrokerClient): Boolean =
    client.capabilities.replay && client.config.kind != com.cloud.apim.otoroshi.extensions.eventbrokers.entities.EventBrokerConnectionKind.RabbitMQ
}

final case class ReplyListenersSettings(
    /** how long the replies of a destination are still read once nothing waits for one */
    idleTimeout: FiniteDuration = 5.minutes,
    /** how many destinations are read at once, for each connection */
    maxListeners: Int = 100
)

object ReplyListenersSettings {
  /** reads the `replies` block of the extension configuration */
  def from(configuration: Configuration): ReplyListenersSettings = {
    val default = ReplyListenersSettings()
    ReplyListenersSettings(
      idleTimeout = configuration.getOptional[FiniteDuration]("replies.idle-timeout").filter(_ > Duration.Zero).getOrElse(default.idleTimeout),
      maxListeners = configuration.getOptional[Int]("replies.max-listeners").filter(_ > 0).getOrElse(default.maxListeners)
    )
  }
}

/**
 * The reply listeners of this node, one per connection and reply destination. Each one is a subscription
 * on the broker: made by the first request that needs it, stopped once no request used it for a while, and
 * no more than a number of them per connection.
 */
final class ReplyListeners(env: Env, connections: ConnectionManager, settings: ReplyListenersSettings = ReplyListenersSettings()) {

  private given ExecutionContext = env.otoroshiExecutionContext

  // everything below is read and written under the lock of this object: a listener is never stopped between the
  // moment a request finds it and the moment it waits for its reply there
  private val listeners                   = mutable.HashMap.empty[(String, String), ReplyListener]
  /** replaced, their connection having another client, while requests still wait for their reply there */
  private val leaving                     = mutable.HashSet.empty[ReplyListener]
  private var ticker: Option[Cancellable] = None
  private var stopped                     = false

  /**
   * the reply to a request about to go out with this client, and the listener that waits for it. an error when the
   * connection has too many destinations in use
   */
  def expect(client: EventBrokerClient, options: JsObject, correlationId: String, timeout: FiniteDuration): Either[String, (ReplyListener, Future[CloudEvent])] = synchronized {
    val connection = client.config.id
    val key        = (connection, Json.stringify(options))
    if (stopped) Left("the replies are no longer read")
    else {
      listeners.get(key).filterNot(_.reads(client)).foreach { old =>
        listeners.remove(key)
        if (old.isIdle) old.stop() else leaving.add(old)
      }
      listeners.get(key).orElse {
        Option.when(makeRoom(connection)) {
          val listener = new ReplyListener(connection, options, env, connections)
          listeners.put(key, listener)
          startSweeping()
          listener
        }
      } match {
        case None           => Left(s"too many reply destinations in use on the connection '$connection': ${settings.maxListeners} at most")
        case Some(listener) => Right((listener, listener.expect(correlationId, timeout)))
      }
    }
  }

  /** how many destinations are read for a connection */
  def count(connection: String): Int = synchronized(listeners.values.count(_.connection == connection) + leaving.count(_.connection == connection))

  /** whether one more listener may be made: the one that was not used for the longest leaves its place, if nothing waits there */
  private def makeRoom(connection: String): Boolean =
    count(connection) < settings.maxListeners || {
      listeners.toSeq.filter((_, l) => l.connection == connection && l.isIdle).minByOption((_, l) => l.lastUsed) match {
        case None             => false
        case Some((key, old)) =>
          listeners.remove(key)
          old.stop()
          true
      }
    }

  private def startSweeping(): Unit = if (ticker.isEmpty) {
    val every = (settings.idleTimeout / 5).max(100.millis).min(30.seconds)
    ticker = Some(env.otoroshiScheduler.scheduleWithFixedDelay(every, every)(() => sweep()))
  }

  private def sweep(): Unit = synchronized {
    val limit = System.currentTimeMillis() - settings.idleTimeout.toMillis
    remove(l => l.isIdle && l.lastUsed < limit)
    leaving.filter(_.isIdle).foreach { l =>
      leaving.remove(l)
      l.stop()
    }
  }

  private def remove(which: ReplyListener => Boolean): Unit =
    listeners.toSeq.filter((_, l) => which(l)).foreach { (key, l) =>
      listeners.remove(key)
      l.stop()
    }

  /** follows the connections of the extension state: the replies of one that is gone are no longer read */
  def sync(ids: Set[String]): Unit = synchronized {
    remove(l => !ids.contains(l.connection))
    leaving.filterNot(l => ids.contains(l.connection)).foreach { l =>
      leaving.remove(l)
      l.stop()
    }
  }

  def stop(): Unit = synchronized {
    stopped = true
    ticker.foreach(_.cancel())
    ticker = None
    remove(_ => true)
    leaving.foreach(_.stop())
    leaving.clear()
  }
}
