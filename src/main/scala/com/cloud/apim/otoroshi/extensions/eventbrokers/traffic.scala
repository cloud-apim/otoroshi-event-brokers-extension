package com.cloud.apim.otoroshi.extensions.eventbrokers

import org.apache.pekko.stream.scaladsl.Source
import otoroshi.env.Env
import play.api.libs.json.*

import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong
import scala.collection.concurrent.TrieMap
import scala.concurrent.{ExecutionContext, Future}
import scala.util.Try

/** what went through a connection, or a route, on this node since it started */
final class TrafficCounters {
  val published       = new AtomicLong(0L)
  val publishFailed   = new AtomicLong(0L)
  val consumed        = new AtomicLong(0L)
  val acked           = new AtomicLong(0L)
  val subscriptions   = new AtomicLong(0L)
  private val batches = new AtomicLong(0L)
  private val millis  = new AtomicLong(0L)
  private val slowest = new AtomicLong(0L)

  def publishedBatch(ok: Long, failed: Long, took: Long): Unit = {
    published.addAndGet(ok)
    publishFailed.addAndGet(failed)
    batches.incrementAndGet()
    millis.addAndGet(took)
    slowest.accumulateAndGet(took, math.max)
  }

  def json: JsObject = Json.obj(
    "published"      -> published.get(),
    "publish_failed" -> publishFailed.get(),
    "consumed"       -> consumed.get(),
    "acked"          -> acked.get(),
    "subscriptions"  -> subscriptions.get(),
    // how long the broker took to take a batch of events
    "publish_ms"     -> Json.obj("mean" -> (if (batches.get() == 0) 0.0 else millis.get().toDouble / batches.get()), "max" -> slowest.get())
  )
}

/**
 * Where traffic happens, beyond its connection: the route serving it, the channel of an events gateway, and the api
 * key of the caller. Nothing for the webhooks, the reply listeners, the admin api and the integrations.
 */
final case class TrafficScope(
    route: Option[String] = None,
    channel: Option[String] = None,
    apikey: Option[String] = None,
    /** how the events are published or read: http, ndjson, sse, websocket, request, webhook, exporter, workflow, admin */
    access: Option[String] = None,
    /** the webhook the events are read for */
    webhook: Option[String] = None
)

object TrafficScope {
  val none: TrafficScope                   = TrafficScope()
  def access(how: String): TrafficScope    = TrafficScope(access = Some(how))
  def route(id: String): TrafficScope      = TrafficScope(Some(id))

  /** the options naming where a call publishes or reads: the first one said, the connection's default otherwise */
  private val TopicOptions = Seq("topic", "topics", "queue", "stream", "channel", "address", "routing_key", "exchange")

  def topicOf(opts: JsObject): Option[String] =
    TopicOptions.iterator.flatMap(k => (opts \ k).asOpt[String].map(_.trim).filter(_.nonEmpty)).nextOption()
}

/** what the reports know of an event: its type, its content type (the media type alone) and the size of its data */
final case class EventFacts(eventType: Option[String], contentType: Option[String], bytes: Long)

object EventFacts {
  def of(event: CloudEvent, bytes: Long): EventFacts =
    EventFacts(Some(event.`type`), event.datacontenttype.map(CloudEvent.mediaType).filter(_.nonEmpty), bytes)
}

/**
 * what a report is about: a route (or none), a channel (or none), an api key (or none), a connection, a topic (or its
 * default), how it is accessed, a webhook, and the type and the content type of the events (none for what is not an
 * event: the subscriptions themselves)
 */
final case class TrafficKey(
    route: Option[String],
    channel: Option[String],
    connection: String,
    topic: Option[String],
    apikey: Option[String] = None,
    eventType: Option[String] = None,
    contentType: Option[String] = None,
    access: Option[String] = None,
    webhook: Option[String] = None
)

/** what a report says of a key: what moved during the window, and the subscriptions open at its end */
final case class TrafficDelta(
    published: Long,
    publishFailed: Long,
    consumed: Long,
    acked: Long,
    bytesIn: Long,
    bytesOut: Long,
    publishBatches: Long,
    publishMillis: Long,
    publishSlowest: Long,
    subscriptionsOpened: Long,
    subscriptionsOpen: Long,
    delivered: Long = 0L,
    deliveryRetried: Long = 0L,
    deliveryFailed: Long = 0L,
    deadLettered: Long = 0L
) {
  def moved: Boolean = published + publishFailed + consumed + acked + subscriptionsOpened + delivered + deliveryRetried + deliveryFailed + deadLettered > 0
}

/** what moved for one key since the last report */
final class TrafficWindow {
  val published           = new AtomicLong(0L)
  val publishFailed       = new AtomicLong(0L)
  val consumed            = new AtomicLong(0L)
  val acked               = new AtomicLong(0L)
  val bytesIn             = new AtomicLong(0L)
  val bytesOut            = new AtomicLong(0L)
  val batches             = new AtomicLong(0L)
  val millis              = new AtomicLong(0L)
  val slowest             = new AtomicLong(0L)
  val subscriptionsOpened = new AtomicLong(0L)
  /** not reset: what is open now */
  val subscriptionsOpen   = new AtomicLong(0L)
  // the deliveries of a webhook
  val delivered           = new AtomicLong(0L)
  val deliveryRetried     = new AtomicLong(0L)
  val deliveryFailed      = new AtomicLong(0L)
  val deadLettered        = new AtomicLong(0L)

  def drain(): TrafficDelta = TrafficDelta(
    published = published.getAndSet(0L),
    publishFailed = publishFailed.getAndSet(0L),
    consumed = consumed.getAndSet(0L),
    acked = acked.getAndSet(0L),
    bytesIn = bytesIn.getAndSet(0L),
    bytesOut = bytesOut.getAndSet(0L),
    publishBatches = batches.getAndSet(0L),
    publishMillis = millis.getAndSet(0L),
    publishSlowest = slowest.getAndSet(0L),
    subscriptionsOpened = subscriptionsOpened.getAndSet(0L),
    subscriptionsOpen = subscriptionsOpen.get(),
    delivered = delivered.getAndSet(0L),
    deliveryRetried = deliveryRetried.getAndSet(0L),
    deliveryFailed = deliveryFailed.getAndSet(0L),
    deadLettered = deadLettered.getAndSet(0L)
  )
}

/**
 * The traffic of a node between two reports, by route, channel, api key, connection, topic and type of event. A
 * caller naming topics, or types, must not grow it without bound: past `maxTopics` topics (or types) for a route, a
 * channel and a connection in a window, the others are counted under `*`.
 */
final class TrafficReports(maxTopics: Int = 50) {

  private val windows = new TrieMap[TrafficKey, TrafficWindow]()
  private val topics  = new TrieMap[(Option[String], Option[String], String), TrieMap[String, Unit]]()
  private val types   = new TrieMap[(Option[String], Option[String], String), TrieMap[String, Unit]]()
  private val media   = new TrieMap[(Option[String], Option[String], String), TrieMap[String, Unit]]()

  private def capped(seen: TrieMap[(Option[String], Option[String], String), TrieMap[String, Unit]], scope: TrafficScope, connection: String)(value: String): String = {
    val known = seen.getOrElseUpdate((scope.route, scope.channel, connection), new TrieMap[String, Unit]())
    if (known.contains(value) || known.size < maxTopics) {
      known.put(value, ())
      value
    } else "*"
  }

  def key(scope: TrafficScope, connection: String, topic: Option[String], facts: Option[EventFacts] = None): TrafficKey =
    TrafficKey(
      route = scope.route,
      channel = scope.channel,
      connection = connection,
      topic = topic.map(capped(topics, scope, connection)),
      apikey = scope.apikey,
      eventType = facts.flatMap(_.eventType).map(capped(types, scope, connection)),
      contentType = facts.flatMap(_.contentType).map(capped(media, scope, connection)),
      access = scope.access,
      webhook = scope.webhook
    )

  def window(key: TrafficKey): TrafficWindow = windows.getOrElseUpdate(key, new TrafficWindow())

  /**
   * what moved since the last time, and the keys with subscriptions still open. A key idle with nothing
   * open is forgotten
   */
  def drain(): Seq[(TrafficKey, TrafficDelta)] = {
    topics.clear()
    types.clear()
    media.clear()
    windows.toSeq.flatMap { (key, window) =>
      val delta = window.drain()
      if (!delta.moved && delta.subscriptionsOpen <= 0) {
        windows.remove(key, window)
        None
      } else Some(key -> delta)
    }
  }
}

/**
 * The traffic of this node, by connection and by route: kept in memory for the status api, and sent
 * to otoroshi's metrics (`cloud-apim.event-brokers.connections.<id>.*`, `cloud-apim.event-brokers.routes.<id>.*`).
 * By route, channel, connection and topic too, for the reports sent to the analytics (see `TrafficReports`).
 */
final class Traffic(env: Env, maxTopics: Int = 50) {

  private val connections = new TrieMap[String, TrafficCounters]()
  private val routes      = new TrieMap[String, TrafficCounters]()
  private val channels    = new TrieMap[String, TrafficCounters]()
  val reports             = new TrafficReports(maxTopics)

  private def of(connection: String, scope: TrafficScope): Seq[(String, TrafficCounters)] =
    Seq(s"cloud-apim.event-brokers.connections.$connection" -> connections.getOrElseUpdate(connection, new TrafficCounters())) ++
      scope.route.map(r => s"cloud-apim.event-brokers.routes.$r" -> routes.getOrElseUpdate(r, new TrafficCounters())) ++
      (for (r <- scope.route; c <- scope.channel) yield s"cloud-apim.event-brokers.routes.$r.channels.$c" -> channels.getOrElseUpdate(s"$r/$c", new TrafficCounters()))

  private def metrics(f: => Unit): Unit = if (env.metricsEnabled) Try(f)

  /**
   * a batch published: one result per event, and the type and the size of each event when they are known. A batch
   * of several types counts its latency for each of them
   */
  def published(connection: String, scope: TrafficScope, topic: Option[String], results: Seq[PublishResult], events: Seq[EventFacts], took: Long): Unit = {
    val ok     = results.count(_.published).toLong
    val failed = results.count(!_.published).toLong
    of(connection, scope).foreach { (name, counters) =>
      counters.publishedBatch(ok, failed, took)
      metrics {
        if (ok > 0) env.metrics.counterIncOf(s"$name.published", ok)
        if (failed > 0) env.metrics.counterIncOf(s"$name.publish_failed", failed)
        env.metrics.timerUpdate(s"$name.publish", took, TimeUnit.MILLISECONDS)
      }
    }
    val described = results.zipAll(events, PublishResult.failed(new RuntimeException("no result")), EventFacts(None, None, 0L)).take(results.size)
    described.groupBy((_, facts) => (facts.eventType, facts.contentType)).foreach { (_, group) =>
      val window = reports.window(reports.key(scope, connection, topic, Some(group.head._2)))
      window.published.addAndGet(group.count(_._1.published).toLong)
      window.publishFailed.addAndGet(group.count(!_._1.published).toLong)
      window.bytesIn.addAndGet(group.map(_._2.bytes).sum)
      window.batches.incrementAndGet()
      window.millis.addAndGet(took)
      window.slowest.accumulateAndGet(took, math.max)
    }
  }

  private def consumed(connection: String, scope: TrafficScope, window: TrafficWindow, bytes: Long): Unit = {
    of(connection, scope).foreach { (name, counters) =>
      counters.consumed.incrementAndGet()
      metrics(env.metrics.counterInc(s"$name.consumed"))
    }
    window.consumed.incrementAndGet()
    window.bytesOut.addAndGet(bytes)
    ()
  }

  private def acked(connection: String, scope: TrafficScope, window: TrafficWindow): Unit = {
    of(connection, scope).foreach { (name, counters) =>
      counters.acked.incrementAndGet()
      metrics(env.metrics.counterInc(s"$name.acked"))
    }
    window.acked.incrementAndGet()
    ()
  }

  private def subscriptions(connection: String, scope: TrafficScope, window: TrafficWindow, delta: Long): Unit = {
    of(connection, scope).foreach { (name, counters) =>
      val now = counters.subscriptions.addAndGet(delta)
      metrics(env.metrics.markLong(s"$name.subscriptions", now))
    }
    window.subscriptionsOpen.addAndGet(delta)
    if (delta > 0) window.subscriptionsOpened.addAndGet(delta)
    ()
  }

  /** counts what a subscription delivers and acks, and that it is open while it streams */
  def watch(client: EventBrokerClient, scope: TrafficScope, topic: Option[String] = None)(source: Source[ReceivedEvent, ?]): Source[ReceivedEvent, ?] = {
    val connection = client.config.id
    // one key for the whole subscription, so that it closes where it opened. its window is looked up each
    // time: a report may have forgotten an idle one (never one with this subscription open)
    val key        = reports.key(scope, connection, topic)
    def window()   = reports.window(key)
    val kind       = client.config.kind
    source
      .map { received =>
        // the type the caller gets: the one of the cloudevent the binding of the broker reads
        val typed = reports.key(scope, connection, topic, Try(EventFacts.of(CloudEventBindings.fromMessage(received.message, kind), received.message.data.size.toLong)).toOption)
        consumed(connection, scope, reports.window(typed), received.message.data.size.toLong)
        new ReceivedEvent(received.message, () => received.ack().map(_ => acked(connection, scope, reports.window(typed)))(using ExecutionContext.parasitic))
      }
      .mapMaterializedValue { mat =>
        subscriptions(connection, scope, window(), 1L)
        mat
      }
      .watchTermination() { (mat, done) =>
        done.onComplete(_ => subscriptions(connection, scope, window(), -1L))(using ExecutionContext.parasitic)
        mat
      }
  }

  /** counts a batch published: one result per event; `events` what is known of each, in order, when it is */
  def publishing(client: EventBrokerClient, scope: TrafficScope, topic: Option[String] = None, events: Seq[EventFacts] = Seq.empty)(
      batch: => Future[Seq[PublishResult]]
  )(using ec: ExecutionContext): Future[Seq[PublishResult]] = {
    val start = System.currentTimeMillis()
    batch.andThen { case scala.util.Success(results) =>
      published(client.config.id, scope, topic, results, events, System.currentTimeMillis() - start)
    }
  }

  /** what happened to an event a webhook delivers: `delivered`, `retried`, `failed` or `dead_lettered` */
  def delivery(connection: String, scope: TrafficScope, topic: Option[String], event: CloudEvent, outcome: String): Unit = {
    val window = reports.window(reports.key(scope, connection, topic, Some(EventFacts.of(event, event.data.map(_.size.toLong).getOrElse(0L)))))
    outcome match {
      case "delivered"     => window.delivered.incrementAndGet()
      case "retried"       => window.deliveryRetried.incrementAndGet()
      case "failed"        => window.deliveryFailed.incrementAndGet()
      case "dead_lettered" => window.deadLettered.incrementAndGet()
      case _               => 0L
    }
    ()
  }

  def connectionJson(id: String): JsObject = connections.get(id).map(_.json).getOrElse(new TrafficCounters().json)

  def json: JsObject = jsonOf(_ => true, _ => true)

  /** the counters of some connections and of some routes, by their ids */
  def jsonOf(connection: String => Boolean, route: String => Boolean): JsObject = Json.obj(
    "connections" -> JsObject(connections.toSeq.filter((id, _) => connection(id)).sortBy(_._1).map((id, c) => id -> c.json)),
    "routes"      -> JsObject(routes.toSeq.filter((id, _) => route(id)).sortBy(_._1).map((id, c) => id -> c.json)),
    // `<route id>/<channel>`: the channels of the events gateways
    "channels"    -> JsObject(channels.toSeq.filter((id, _) => route(id.take(id.lastIndexOf('/')))).sortBy(_._1).map((id, c) => id -> c.json))
  )
}

object Traffic {
  /** the traffic of the extension, when it runs */
  def of(env: Env): Option[Traffic] =
    env.adminExtensions.extension[otoroshi_plugins.com.cloud.apim.otoroshi.extensions.eventbrokers.EventBrokersExtension].map(_.traffic)
}
