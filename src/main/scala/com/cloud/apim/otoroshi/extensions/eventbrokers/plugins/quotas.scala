package com.cloud.apim.otoroshi.extensions.eventbrokers.plugins

import com.cloud.apim.otoroshi.extensions.eventbrokers.*
import org.apache.pekko.stream.scaladsl.Source
import org.joda.time.{DateTime, DateTimeZone}
import otoroshi.env.Env
import otoroshi.utils.TypedMap
import otoroshi.utils.syntax.implicits.*
import play.api.libs.json.*
import play.api.libs.typedmap.TypedKey

import scala.concurrent.{ExecutionContext, Future}
import scala.util.*

/**
 * The quotas of the messages of a consumer: what a plan of a route grants each of its consumers. A call of
 * the plugins of a route is one publication of a batch, or one stream of events however long it lasts: the quotas of the
 * calls of a route cannot say how many events went through. These quotas count the events themselves, published and
 * consumed apart.
 *
 * The plugin `EventBrokersQuota` sits beside the plugin of the route (the plugins of a plan, of a route): it says the
 * quotas of the call and the consumer they count. The plugins that publish and consume count each event against them:
 * an event published over the quota is not published (its result says so), a stream of events consumed ends when the
 * quota is reached. The windows are a minute, the current day and the current month, in UTC; 0 is no limit. The
 * counters are in the shared datastore: the quotas hold across a cluster.
 */
object MessageQuota {

  enum Direction(val key: String, val label: String) {
    case Published extends Direction("published", "published")
    case Consumed  extends Direction("consumed", "consumed")
  }

  case class Limits(perMinute: Long = 0L, perDay: Long = 0L, perMonth: Long = 0L) {
    def isEmpty: Boolean = perMinute <= 0L && perDay <= 0L && perMonth <= 0L
    def json: JsValue    = Json.obj("per_minute" -> perMinute, "per_day" -> perDay, "per_month" -> perMonth)
  }

  object Limits {
    def read(json: JsValue): Limits =
      Limits(json.select("per_minute").asOpt[Long].getOrElse(0L), json.select("per_day").asOpt[Long].getOrElse(0L), json.select("per_month").asOpt[Long].getOrElse(0L))
  }

  case class Config(partitionBy: String = "${apikey.clientId}", published: Limits = Limits(), consumed: Limits = Limits()) extends otoroshi.next.plugins.api.NgPluginConfig {
    def json: JsValue    = Config.format.writes(this)
    def isEmpty: Boolean = published.isEmpty && consumed.isEmpty
    def limits(direction: Direction): Limits = if (direction == Direction.Published) published else consumed
  }

  object Config {
    val default = Config()
    val format  = new Format[Config] {
      override def writes(o: Config): JsValue             = Json.obj("partition_by" -> o.partitionBy, "published" -> o.published.json, "consumed" -> o.consumed.json)
      override def reads(json: JsValue): JsResult[Config] = Try {
        Config(
          partitionBy = json.select("partition_by").asOpt[String].map(_.trim).filter(_.nonEmpty).getOrElse(default.partitionBy),
          published = json.select("published").asOpt[JsObject].map(Limits.read).getOrElse(Limits()),
          consumed = json.select("consumed").asOpt[JsObject].map(Limits.read).getOrElse(Limits())
        )
      } match {
        case Failure(e) => JsError(e.getMessage)
        case Success(v) => JsSuccess(v)
      }
    }
    val configFlow = Seq("partition_by", "published", "consumed")
    private def limitsSchema(what: String) = Json.obj(
      "type"   -> "form",
      "label"  -> s"Events $what",
      "flow"   -> Json.arr("per_minute", "per_day", "per_month"),
      "schema" -> Json.obj(
        "per_minute" -> Json.obj("type" -> "number", "label" -> s"Events $what per minute", "props" -> Json.obj("help" -> "0: no limit")),
        "per_day"    -> Json.obj("type" -> "number", "label" -> s"Events $what per day", "props" -> Json.obj("help" -> "0: no limit, the current day in UTC")),
        "per_month"  -> Json.obj("type" -> "number", "label" -> s"Events $what per month", "props" -> Json.obj("help" -> "0: no limit, the current month in UTC"))
      )
    )
    val configSchema = Some(
      Json.obj(
        "partition_by" -> Json.obj("type" -> "string", "label" -> "Count by", "props" -> Json.obj("help" -> "an expression: ${apikey.clientId}, ${apikey.metadata.team}…")),
        "published"    -> limitsSchema("published"),
        "consumed"     -> limitsSchema("consumed")
      )
    )
  }

  // the quotas a call counts against, and the consumer they count: resolved when the plugin ran
  case class Scope(config: Config, partition: String)

  val ScopeKey = TypedKey[Scope]("cloud-apim.event-brokers.MessageQuotaScope")

  // what the expression language answers when it finds nothing
  private def found(value: String): Boolean = value.nonEmpty && value != "bad-expr" && !value.startsWith("no-") && !value.contains("${")

  // An api key may have quotas of its own: its `event_brokers_quota` metadata,
  // `published.per_minute=N,published.per_day=N,published.per_month=N,consumed.per_minute=N,…` (any of them, comma or
  // space separated, 0 for no limit), replaces the windows it names for its calls; the others stay the ones of the plugin.
  val MetadataKey = "event_brokers_quota"
  private val Windows = Set("per_minute", "per_day", "per_month")

  /** the windows a key names, by direction: what is not a window with a whole number of zero or more is ignored */
  def windowsOf(value: String): Map[(String, String), Long] =
    value.split("[,\\s]+").toSeq.map(_.trim).filter(_.nonEmpty).flatMap { entry =>
      entry.split("=", 2) match {
        case Array(k, v) =>
          k.trim.toLowerCase.split("\\.", 2) match {
            case Array(direction, window) if Direction.values.exists(_.key == direction) && Windows.contains(window) =>
              v.trim.toLongOption.filter(_ >= 0L).map((direction, window) -> _)
            case _ => None
          }
        case _ => None
      }
    }.toMap

  /** the quotas of the calls of an api key: the ones of the plugin, with the windows the key names */
  def forKey(config: Config, metadata: Map[String, String]): Config =
    metadata.get(MetadataKey).map(windowsOf).filter(_.nonEmpty) match {
      case None          => config
      case Some(windows) =>
        def overridden(direction: Direction, limits: Limits): Limits = Limits(
          perMinute = windows.getOrElse((direction.key, "per_minute"), limits.perMinute),
          perDay = windows.getOrElse((direction.key, "per_day"), limits.perDay),
          perMonth = windows.getOrElse((direction.key, "per_month"), limits.perMonth)
        )
        config.copy(published = overridden(Direction.Published, config.published), consumed = overridden(Direction.Consumed, config.consumed))
    }

  def scopeOf(plugin: Config, attrs: TypedMap)(using env: Env): Option[Scope] = {
    val config = forKey(plugin, attrs.get(otoroshi.plugins.Keys.ApiKeyKey).map(_.metadata).getOrElse(Map.empty))
    if (config.isEmpty) None
    else {
      val partition = otoroshi.el.GlobalExpressionLanguage.apply(config.partitionBy, attrs, env).trim
      // a consumer the expression does not find counts with the others it does not find
      Some(Scope(config, if (found(partition)) partition.toLowerCase else "unknown"))
    }
  }

  /** None when `n` events fit in the quotas of the call (or when it has none), the reason they do not otherwise */
  def take(attrs: TypedMap, direction: Direction, n: Long = 1L)(using env: Env, ec: ExecutionContext): Future[Option[String]] =
    attrs.get(ScopeKey).filterNot(_.config.limits(direction).isEmpty) match {
      case None        => Future.successful(None)
      case Some(scope) =>
        val limits  = scope.config.limits(direction)
        val now     = DateTime.now(DateTimeZone.UTC)
        val segment = scope.partition.sha256.take(32)
        val windows = Seq(
          (limits.perMinute, s"m:${System.currentTimeMillis() / 60000L}", 60000L, "a minute"),
          (limits.perDay, s"d:${now.toString("yyyy-MM-dd")}", 2L * 86400000L, "a day"),
          (limits.perMonth, s"M:${now.toString("yyyy-MM")}", 32L * 86400000L, "a month")
        ).filter(_._1 > 0L)
        Future
          .sequence(windows.map { case (limit, window, ttl, label) =>
            val key = s"${env.storageRoot}:event-brokers:quota:${direction.key}:$segment:$window"
            env.datastores.rawDataStore.incrby(key, n).flatMap { count =>
              (if (count == n) env.datastores.rawDataStore.pexpire(key, ttl) else Future.successful(true)).map(_ => (count, limit, label))
            }
          })
          .map(_.collectFirst { case (count, limit, label) if count > limit => s"the quota of the events ${direction.label} is exceeded: $limit $label" })
    }

  /** the events of a subscription, until the quota of the events consumed is reached: then the stream ends */
  def limit(attrs: TypedMap, source: Source[ReceivedEvent, ?])(using env: Env, ec: ExecutionContext): Source[ReceivedEvent, ?] =
    attrs.get(ScopeKey).filterNot(_.config.consumed.isEmpty) match {
      case None    => source
      case Some(_) => source.mapAsync(1)(received => take(attrs, Direction.Consumed).map(exceeded => (exceeded, received))).takeWhile(_._1.isEmpty).map(_._2)
    }
}
