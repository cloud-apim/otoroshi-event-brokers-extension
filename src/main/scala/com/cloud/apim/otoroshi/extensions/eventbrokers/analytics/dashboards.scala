package com.cloud.apim.otoroshi.extensions.eventbrokers.analytics

import otoroshi.env.Env
import otoroshi.models.EntityLocation
import otoroshi.next.analytics.exporter.UserAnalyticsExporterSettings
import otoroshi.next.analytics.models.{UserDashboard, Widget}
import otoroshi.security.IdGenerator
import play.api.Logger
import play.api.libs.json.*

import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.{ExecutionContext, Future}

final case class DashboardSpec(defaultId: String, name: String, description: String, widgets: Seq[Widget])

/** the dashboards installed with the extension: ordinary user dashboards, free to rearrange, extend or delete */
object EventBrokersDashboards {

  def widget(id: String, title: String, query: String, kind: String, width: Int, height: Int, format: Option[String] = None, params: JsObject = Json.obj(), options: JsObject = Json.obj()): Widget =
    Widget(
      id = id,
      title = title,
      query = query,
      params = params,
      `type` = kind,
      width = width,
      height = height,
      options = format.map(f => Json.obj("format" -> f)).getOrElse(Json.obj()) ++ options
    )

  private def metric(id: String, title: String, query: String, format: String = "count") = widget(id, title, query, "metric", 1, 1, Some(format))
  private val Stacked                                                                    = Json.obj("stacked" -> true)
  private val Top10                                                                      = Json.obj("top_n" -> 10)

  val Overview: DashboardSpec = DashboardSpec(
    "cloud-apim-event-brokers-overview",
    "Event Brokers - Overview",
    "What goes through the brokers: events published and consumed, failures, latency, consumers, outages",
    Seq(
      metric("published", "Events published", "cloudapim_events_published_total"),
      metric("consumed", "Events consumed", "cloudapim_events_consumed_total"),
      metric("failure-rate", "Publish failure rate", "cloudapim_events_publish_failure_rate", "percent"),
      metric("latency", "Publish latency", "cloudapim_events_publish_latency_avg", "ms"),
      widget("traffic", "Events over time", "cloudapim_events_traffic_over_time", "area", 4, 2, options = Stacked),
      widget("channels", "Busiest channels", "cloudapim_events_top_channels", "bar", 2, 2, params = Top10),
      widget("connections", "Events by connection", "cloudapim_events_by_connection", "donut", 2, 2),
      widget("subscribers", "Open subscriptions", "cloudapim_events_subscribers_over_time", "area", 2, 2),
      widget("latency-ts", "Publish latency (ms)", "cloudapim_events_publish_latency_over_time", "line", 2, 2),
      widget("topics", "Busiest topics", "cloudapim_events_top_topics", "bar", 2, 2, params = Top10),
      widget("brokers", "Events by broker", "cloudapim_events_by_broker", "pie", 2, 2),
      widget("apikeys", "Busiest api keys", "cloudapim_events_top_apikeys", "bar", 2, 2, params = Top10),
      widget("types", "Events by type", "cloudapim_events_series_by", "line", 2, 2, params = Json.obj("by" -> "type", "top_n" -> 5)),
      widget("access", "Events by access", "cloudapim_events_series_by", "area", 2, 2, params = Json.obj("by" -> "access"), options = Stacked),
      widget("webhooks", "Webhook deliveries", "cloudapim_events_webhook_deliveries_over_time", "area", 2, 2, options = Stacked),
      metric("outages", "Connection outages", "cloudapim_events_connection_outages_total"),
      metric("refused", "Events refused", "cloudapim_events_publish_failed_total"),
      metric("bytes-in", "Bytes published", "cloudapim_events_bytes_in_total", "bytes"),
      metric("bytes-out", "Bytes consumed", "cloudapim_events_bytes_out_total", "bytes"),
      widget("channels-table", "Channels", "cloudapim_events_channels_table", "table", 4, 3),
      widget("states", "Connection states", "cloudapim_events_connection_changes", "table", 4, 3)
    )
  )

  val all: Seq[DashboardSpec] = Seq(Overview)
}

/**
 * Installs the dashboards of the extension as user dashboards, like the platform installs its own: only
 * the missing ones (matched on a metadata marker, not on their name), once a user analytics exporter is
 * active, and a default nobody edited follows the newer versions of the extension.
 */
object DashboardSeeding {

  private val logger = Logger("cloud-apim-event-brokers-dashboards")

  val DefaultIdKey: String      = "otoroshi-default-id"
  val DefaultVersionKey: String = "otoroshi-default-version"
  val DefaultVersion: String    = "1"
  val DefaultHashKey: String    = "otoroshi-default-hash"

  private val seeded = new AtomicBoolean(false)

  private def build(spec: DashboardSpec)(using env: Env): UserDashboard = UserDashboard(
    location = EntityLocation.default,
    id = IdGenerator.namedId("dashboard", env),
    name = spec.name,
    description = spec.description,
    tags = Seq("cloud-apim", "event-brokers"),
    metadata = Map(DefaultIdKey -> spec.defaultId, DefaultVersionKey -> DefaultVersion, DefaultHashKey -> hash(spec)),
    enabled = true,
    widgets = spec.widgets,
    defaults = Json.obj()
  )

  def hash(name: String, description: String, widgets: Seq[Widget]): String = {
    val content = Json.stringify(Json.obj("name" -> name, "description" -> description, "widgets" -> JsArray(widgets.map(_.json))))
    java.security.MessageDigest.getInstance("SHA-256").digest(content.getBytes("UTF-8")).map("%02x".format(_)).mkString
  }

  def hash(spec: DashboardSpec): String = hash(spec.name, spec.description, spec.widgets)

  /** an installed default is replaced by a newer one only if nobody touched it */
  def upgradable(installed: UserDashboard, spec: DashboardSpec): Boolean =
    installed.metadata.get(DefaultHashKey).exists { installedHash =>
      installedHash == hash(installed.name, installed.description, installed.widgets) && installedHash != hash(spec)
    }

  /** leader only (or standalone), once per process, never a reason to fail a sync */
  def seedIfMissing(specs: Seq[DashboardSpec])(using env: Env, ec: ExecutionContext): Future[Unit] =
    if (seeded.get() || !(env.clusterConfig.mode.isOff || env.clusterConfig.mode.isLeader)) Future.successful(())
    else
      UserAnalyticsExporterSettings.findActiveAnalyticsExporter
        .flatMap {
          case None    => Future.successful(())
          case Some(_) =>
            env.datastores.userDashboardDataStore.findAll().flatMap { existing =>
              val present  = existing.flatMap(_.metadata.get(DefaultIdKey)).toSet
              val missing  = specs.filterNot(s => present.contains(s.defaultId))
              val upgrades = for {
                spec      <- specs
                installed <- existing.filter(_.metadata.get(DefaultIdKey).contains(spec.defaultId))
                if upgradable(installed, spec)
              } yield build(spec).copy(id = installed.id, location = installed.location, enabled = installed.enabled)
              Future.sequence((missing.map(build) ++ upgrades).map(d => env.datastores.userDashboardDataStore.set(d))).map { _ =>
                seeded.set(true)
                if (missing.nonEmpty) logger.info(s"seeded ${missing.size} default dashboard(s): ${missing.map(_.name).mkString(", ")}")
                if (upgrades.nonEmpty) logger.info(s"updated ${upgrades.size} unmodified default dashboard(s): ${upgrades.map(_.name).mkString(", ")}")
                ()
              }
            }
        }
        .recover { case e: Throwable =>
          logger.warn(s"could not seed the default dashboards: ${e.getMessage}")
          ()
        }
}
