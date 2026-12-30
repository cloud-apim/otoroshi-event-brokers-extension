package otoroshi_plugins.com.cloud.apim.otoroshi.extensions.eventbrokers

import org.apache.pekko.stream.scaladsl.{Source, StreamConverters}
import org.apache.pekko.util.ByteString
import com.cloud.apim.otoroshi.extensions.eventbrokers.{AdminCall, ConnectionManager, ConnectionManagerSettings, ConnectionTryout, EventBrokerTrafficReport, EventBrokersWorkflows, ReplyListeners, ReplyListenersSettings, Traffic, WebhookLocks, WebhookManager, WebhookManagerSettings}
import com.cloud.apim.otoroshi.extensions.eventbrokers.studio.{EventsStudio, EventsStudioApi}
import com.cloud.apim.otoroshi.extensions.eventbrokers.analytics.{DashboardSeeding, EventBrokersConnectionsProjection, EventBrokersDashboards, EventBrokersQueries, EventBrokersTrafficProjection}
import com.cloud.apim.otoroshi.extensions.eventbrokers.entities._
import otoroshi.env.Env
import otoroshi.models._
import otoroshi.next.extensions._
import otoroshi.utils.cache.types.UnboundedTrieMap
import otoroshi.utils.syntax.implicits._
import org.apache.pekko.actor.Cancellable
import org.apache.pekko.stream.Materializer
import play.api.Logger
import play.api.libs.json.{JsArray, JsObject, Json}
import play.api.mvc.{RequestHeader, Result, Results}

import scala.concurrent.{ExecutionContext, Future}
import java.util.concurrent.atomic.{AtomicLong, AtomicReference}
import scala.concurrent.duration.{DurationInt, FiniteDuration}

class EventBrokersExtensionDatastores(env: Env, extensionId: AdminExtensionId) {
  val eventBrokerConnectionDatastore: EventBrokerConnectionDatastore = new KvEventBrokerConnectionDatastore(extensionId, env.datastores.redis, env)
  val eventBrokerWebhookDatastore: EventBrokerWebhookDatastore       = new KvEventBrokerWebhookDatastore(extensionId, env.datastores.redis, env)
}

class EventBrokersExtensionState {

  private val _connections = new UnboundedTrieMap[String, EventBrokerConnection]()
  def connection(id: String): Option[EventBrokerConnection] = _connections.get(id)
  def allConnections(): Seq[EventBrokerConnection]          = _connections.values.toSeq
  def updateConnections(values: Seq[EventBrokerConnection]): Unit = {
    _connections.addAll(values.map(v => (v.id, v))).remAll(_connections.keySet.toSeq.diff(values.map(_.id)))
  }

  private val _webhooks = new UnboundedTrieMap[String, EventBrokerWebhook]()
  def webhook(id: String): Option[EventBrokerWebhook] = _webhooks.get(id)
  def allWebhooks(): Seq[EventBrokerWebhook]          = _webhooks.values.toSeq
  def updateWebhooks(values: Seq[EventBrokerWebhook]): Unit = {
    _webhooks.addAll(values.map(v => (v.id, v))).remAll(_webhooks.keySet.toSeq.diff(values.map(_.id)))
  }
}

class EventBrokersExtension(val env: Env) extends AdminExtension {

  private lazy val datastores = new EventBrokersExtensionDatastores(env, id)

  lazy val states = new EventBrokersExtensionState()

  val logger = Logger("cloud-apim-event-brokers-extension")

  override def id: AdminExtensionId = AdminExtensionId("cloud-apim.extensions.EventBrokers")

  override def name: String = "Event Brokers Extension"

  override def description: Option[String] = "This extensions provides several plugins and connector deal with event brokers through Otoroshi".some

  override def enabled: Boolean = env.isDev || configuration.getOptional[Boolean]("enabled").getOrElse(false)

  /** the broker clients of this node */
  lazy val connections: ConnectionManager =
    new ConnectionManager(env, ConnectionManagerSettings.from(configuration), _.newClientInstance()(using env))

  /** the webhooks this node delivers: in a cluster, one node at a time each, decided in a shared redis */
  lazy val webhooks: WebhookManager = {
    val settings = WebhookManagerSettings.from(configuration)
    new WebhookManager(env, settings, connections, node => WebhookLocks(env, settings, node))
  }

  /** what goes through the connections and the routes of this node */
  lazy val traffic: Traffic = new Traffic(env, configuration.getOptional[Int]("traffic.max-topics").filter(_ > 0).getOrElse(50))

  /** how often the traffic of this node is reported to the analytics: 0 for never */
  private lazy val trafficReportInterval: FiniteDuration =
    configuration.getOptional[FiniteDuration]("traffic.report-interval").getOrElse(30.seconds)

  private val trafficReporting = new AtomicReference[Option[Cancellable]](None)
  private val lastTrafficReport = new AtomicLong(System.currentTimeMillis())

  /** what moved since the last report, one event per route, channel, connection and topic */
  def reportTraffic(): Unit = {
    given Env = env
    val now   = System.currentTimeMillis()
    val from  = lastTrafficReport.getAndSet(now)
    traffic.reports.drain().foreach { (key, delta) =>
      EventBrokerTrafficReport(key, delta, key.route.flatMap(env.proxyState.route), states.connection(key.connection), key.apikey.flatMap(env.proxyState.apikey), key.webhook.flatMap(states.webhook), from, now, env).toAnalytics()
    }
  }

  /** the replies this node waits for, for the request reply plugin */
  lazy val replies: ReplyListeners = new ReplyListeners(env, connections, ReplyListenersSettings.from(configuration))

  /** Events Studio: its page, assets and console, and its admin api */
  lazy val studio: EventsStudio       = new EventsStudio(env)
  lazy val studioApi: EventsStudioApi = new EventsStudioApi(env, this)

  override def backofficeAuthRoutes(): Seq[AdminExtensionBackofficeAuthRoute] = studio.backofficeRoutes

  override def start(): Unit = {
    logger.info("the 'Event Brokers Extension' is enabled !")
    KafkaProperties.configure(configuration)
    connections.start()
    EventBrokersWorkflows.register()
    if (trafficReportInterval.toMillis > 0) {
      given ExecutionContext = env.otoroshiExecutionContext
      lastTrafficReport.set(System.currentTimeMillis())
      trafficReporting.set(Some(env.otoroshiScheduler.scheduleAtFixedRate(trafficReportInterval, trafficReportInterval)(() => {
        try reportTraffic()
        catch { case e: Throwable => logger.warn(s"could not report the traffic: ${e.getMessage}") }
      })))
    }
  }

  override def stop(): Unit = {
    trafficReporting.getAndSet(None).foreach { reporting =>
      reporting.cancel()
      scala.util.Try(reportTraffic())
    }
    replies.stop()
    webhooks.stop()
    connections.stop()
  }

  /** what an admin api route of this extension answers for what is not there, or not for its caller to see */
  private def notFound(message: String): Future[Result] =
    Results.NotFound(Json.obj("error" -> "not_found", "error_description" -> message)).vfuture

  /**
   * a route about one connection, for who may read it (or write it): as the generic admin api does, a connection its
   * caller cannot read is an unknown one
   */
  private def connectionRoute(method: String, path: String, writes: Boolean = false)(
      handle: (String, RequestHeader, Option[Source[ByteString, ?]]) => ExecutionContext ?=> Env ?=> Future[Result]
  ): AdminExtensionAdminApiRoute =
    AdminExtensionAdminApiRoute(
      method,
      s"/api/extensions/cloud-apim/event-brokers/connections/:id/$path",
      writes,
      (ctx, request, apikey, body) => {
        given ExecutionContext = env.otoroshiExecutionContext
        given Env              = env
        val call               = AdminCall(apikey, request)
        val id                 = ctx.named("id").getOrElse("")
        states.connection(id) match {
          case Some(connection) if call.canUserRead(connection) =>
            if (writes && !call.canUserWrite(connection))
              Results.Forbidden(Json.obj("error" -> "forbidden", "error_description" -> s"you cannot write the event broker connection '$id'")).vfuture
            else handle(id, request, body)
          case _                                                => notFound(s"there is no event broker connection '$id'")
        }
      }
    )

  // what is gone (a deleted route still has its counters) is only for who sees everything
  private def readsConnection(call: AdminCall, id: String): Boolean = {
    given Env = env
    states.connection(id).map(c => call.canUserRead(c)).getOrElse(call.userIsSuperAdmin)
  }

  private def readsWebhook(call: AdminCall, id: String): Boolean = {
    given Env = env
    states.webhook(id).map(w => call.canUserRead(w)).getOrElse(call.userIsSuperAdmin)
  }

  private def readsRoute(call: AdminCall, id: String): Boolean = {
    given Env = env
    env.proxyState.route(id).map(r => call.canUserRead(r)).getOrElse(call.userIsSuperAdmin)
  }

  private def idOf(status: JsObject): String = (status \ "id").asOpt[String].getOrElse("")

  // what this node sees: every node has its own clients, and the admin api answers for the node
  // serving it (the leader, in a cluster). otoroshi checks nothing on the routes of an extension: each one
  // answers for what its caller may read
  override def adminApiRoutes(): Seq[AdminExtensionAdminApiRoute] = studioApi.routes ++ Seq(
    AdminExtensionAdminApiRoute(
      "GET",
      "/api/extensions/cloud-apim/event-brokers/connections/_status",
      false,
      (_, request, apikey, _) => {
        val call = AdminCall(apikey, request)
        val all  = connections.statusesJson().filter(s => readsConnection(call, idOf(s)))
        Results.Ok(Json.obj("node" -> nodeJson, "connections" -> JsArray(all.map(withTraffic)))).vfuture
      }
    ),
    AdminExtensionAdminApiRoute(
      "GET",
      "/api/extensions/cloud-apim/event-brokers/_traffic",
      false,
      (_, request, apikey, _) => {
        val call = AdminCall(apikey, request)
        Results.Ok(traffic.jsonOf(readsConnection(call, _), readsRoute(call, _)) ++ Json.obj("node" -> nodeJson)).vfuture
      }
    ),
    connectionRoute("GET", "_lag")((id, request, _) => ConnectionTryout.lag(connections, id, request)),
    connectionRoute("POST", "_publish", writes = true)((id, request, body) => ConnectionTryout.publish(connections, id, request, body)),
    connectionRoute("GET", "_peek")((id, request, _) => ConnectionTryout.peek(connections, id, request)),
    AdminExtensionAdminApiRoute(
      "GET",
      "/api/extensions/cloud-apim/event-brokers/webhooks/_status",
      false,
      (_, request, apikey, _) => {
        given ExecutionContext = env.otoroshiExecutionContext
        val call               = AdminCall(apikey, request)
        webhooks.statusesJson().map { all =>
          Results.Ok(Json.obj("node" -> (nodeJson ++ webhooks.json), "webhooks" -> JsArray(all.filter(s => readsWebhook(call, idOf(s))))))
        }
      }
    ),
    AdminExtensionAdminApiRoute(
      "GET",
      "/api/extensions/cloud-apim/event-brokers/webhooks/:id/_status",
      false,
      (ctx, request, apikey, _) => {
        given ExecutionContext = env.otoroshiExecutionContext
        val call               = AdminCall(apikey, request)
        ctx.named("id").filter(readsWebhook(call, _)).map(webhooks.statusJson).getOrElse(Future.successful(None)).flatMap {
          case Some(status) => Results.Ok(status ++ Json.obj("node" -> (nodeJson ++ webhooks.json))).vfuture
          case None         => notFound("no such webhook delivered by this node (unknown, or disabled)")
        }
      }
    ),
    connectionRoute("GET", "_status")((id, _, _) =>
      connections.statusJson(id) match {
        case Some(status) => Results.Ok(withTraffic(status) ++ Json.obj("node" -> nodeJson)).vfuture
        case None         => notFound("no such connection")
      }
    )
  )

  private def nodeJson: JsObject = Json.obj("cluster_mode" -> env.clusterConfig.mode.name)

  private def withTraffic(status: JsObject): JsObject =
    (status \ "id").asOpt[String].map(id => status ++ Json.obj("traffic" -> traffic.connectionJson(id))).getOrElse(status)

  override def frontendExtensions(): Seq[AdminExtensionFrontendExtension] = Seq(
    AdminExtensionFrontendExtension(
      path = "/extensions/assets/cloud-apim/extensions/event-brokers/extension.js"
    )
  )

  def getResourceCode(path: String): String = {
    given ec: ExecutionContext = env.otoroshiExecutionContext
    given mat: Materializer    = env.otoroshiMaterializer
    env.environment.resourceAsStream(path)
      .map(stream => StreamConverters.fromInputStream(() => stream).runFold(ByteString.empty)(_++_).awaitf(10.seconds).utf8String)
      .getOrElse(s"'resource ${path} not found !'")
  }

  lazy val eventBrokerConnectionsPageCode = getResourceCode("cloudapim/extensions/event-brokers/EventBrokerConnectionsPage.js")
  lazy val eventBrokerWebhooksPageCode    = getResourceCode("cloudapim/extensions/event-brokers/EventBrokerWebhooksPage.js")
  lazy val imgCode = getResourceCode("cloudapim/extensions/event-brokers/icon.svg")

  override def assets(): Seq[AdminExtensionAssetRoute] = studio.assetRoutes ++ Seq(
    AdminExtensionAssetRoute(
      path = "/extensions/assets/cloud-apim/extensions/event-brokers/icon.svg",
      handle = (_: AdminExtensionRouterContext[AdminExtensionAssetRoute], _: RequestHeader) => {
        Results.Ok(imgCode).as("image/svg+xml").vfuture
      }
    ),
    AdminExtensionAssetRoute(
      path = "/extensions/assets/cloud-apim/extensions/event-brokers/extension.js",
      handle = (_: AdminExtensionRouterContext[AdminExtensionAssetRoute], _: RequestHeader) => {
        Results.Ok(
          s"""(function() {
             |  const extensionId = "${id.value}";
             |  Otoroshi.registerExtension(extensionId, false, (ctx) => {
             |
             |    const dependencies = ctx.dependencies;
             |
             |    const React     = dependencies.react;
             |    const _         = dependencies.lodash;
             |    const Component = React.Component;
             |    const uuid      = dependencies.uuid;
             |    const Table     = dependencies.Components.Inputs.Table;
             |    const SelectInput = dependencies.Components.Inputs.SelectInput;
             |    const BackOfficeServices = dependencies.BackOfficeServices;
             |
             |    ${eventBrokerConnectionsPageCode}
             |
             |    ${eventBrokerWebhooksPageCode}
             |
             |    return {
             |      id: extensionId,
             |      categories:[{
             |        title: 'Event Brokers',
             |        description: 'All the features provided the Cloud APIM Event Brokers extension',
             |        features: [
             |          {
             |            title: 'Events Studio',
             |            description: 'Event APIs ready to use: brokers, channels, keys, a console and dashboards',
             |            absoluteImg: '/extensions/assets/cloud-apim/extensions/event-brokers/icon.svg',
             |            link: '/extensions/cloud-apim/events-studio',
             |            display: () => true,
             |            icon: () => 'fa-wave-square',
             |          },
             |          {
             |            title: 'Event broker connections',
             |            description: 'All your event broker connections',
             |            absoluteImg: '/extensions/assets/cloud-apim/extensions/event-brokers/icon.svg',
             |            link: '/extensions/cloud-apim/event-brokers/connections',
             |            display: () => true,
             |            icon: () => 'fa-atom',
             |          },
             |          {
             |            title: 'Event broker webhooks',
             |            description: 'Events pushed to http endpoints',
             |            absoluteImg: '/extensions/assets/cloud-apim/extensions/event-brokers/icon.svg',
             |            link: '/extensions/cloud-apim/event-brokers/webhooks',
             |            display: () => true,
             |            icon: () => 'fa-paper-plane',
             |          }
             |        ]
             |      }],
             |      features: [
             |        {
             |          title: 'Events Studio',
             |          description: 'Event APIs ready to use: brokers, channels, keys, a console and dashboards',
             |          absoluteImg: '/extensions/assets/cloud-apim/extensions/event-brokers/icon.svg',
             |          link: '/extensions/cloud-apim/events-studio',
             |          display: () => true,
             |          icon: () => 'fa-wave-square',
             |        },
             |        {
             |          title: 'Event broker connections',
             |          description: 'All your Event broker connections',
             |          absoluteImg: '/extensions/assets/cloud-apim/extensions/event-brokers/icon.svg',
             |          link: '/extensions/cloud-apim/event-brokers/connections',
             |          display: () => true,
             |          icon: () => 'fa-atom',
             |        },
             |        {
             |          title: 'Event broker webhooks',
             |          description: 'Events pushed to http endpoints',
             |          absoluteImg: '/extensions/assets/cloud-apim/extensions/event-brokers/icon.svg',
             |          link: '/extensions/cloud-apim/event-brokers/webhooks',
             |          display: () => true,
             |          icon: () => 'fa-paper-plane',
             |        }
             |      ],
             |      sidebarItems: [
             |        {
             |          title: 'Events Studio',
             |          text: 'Event APIs ready to use',
             |          path: 'extensions/cloud-apim/events-studio',
             |          icon: 'wave-square'
             |        },
             |        {
             |          title: 'Event broker connections',
             |          text: 'All your Event broker connections',
             |          path: 'extensions/cloud-apim/event-brokers/connections',
             |          icon: 'atom'
             |        },
             |        {
             |          title: 'Event broker webhooks',
             |          text: 'Events pushed to http endpoints',
             |          path: 'extensions/cloud-apim/event-brokers/webhooks',
             |          icon: 'paper-plane'
             |        }
             |      ],
             |      searchItems: [
             |        {
             |          action: () => {
             |            window.location.href = `/extensions/cloud-apim/events-studio`
             |          },
             |          env: React.createElement('span', { className: "fas fa-wave-square" }, null),
             |          label: 'Events Studio',
             |          value: 'eventsstudio',
             |        },
             |        {
             |          action: () => {
             |            window.location.href = `/bo/dashboard/extensions/cloud-apim/event-brokers/connections`
             |          },
             |          env: React.createElement('span', { className: "fas fa-atom" }, null),
             |          label: 'Event brokers connections',
             |          value: 'eventbrokerconnections',
             |        },
             |        {
             |          action: () => {
             |            window.location.href = `/bo/dashboard/extensions/cloud-apim/event-brokers/webhooks`
             |          },
             |          env: React.createElement('span', { className: "fas fa-paper-plane" }, null),
             |          label: 'Event brokers webhooks',
             |          value: 'eventbrokerwebhooks',
             |        }
             |      ],
             |      dangerZoneParts: [
             |        {
             |          title: 'Events Studio',
             |          flow: [
             |            `extensions.cloud-apim_extensions_eventbrokers.eventsstudio.enabled`,
             |            `extensions.cloud-apim_extensions_eventbrokers.eventsstudio.domain`,
             |            `extensions.cloud-apim_extensions_eventbrokers.eventsstudio.exposure`,
             |            `extensions.cloud-apim_extensions_eventbrokers.eventsstudio.public_scheme`,
             |            `extensions.cloud-apim_extensions_eventbrokers.eventsstudio.public_port`,
             |            `extensions.cloud-apim_extensions_eventbrokers.eventsstudio.default_throttling_quota`,
             |            `extensions.cloud-apim_extensions_eventbrokers.eventsstudio.default_daily_quota`,
             |            `extensions.cloud-apim_extensions_eventbrokers.eventsstudio.default_monthly_quota`,
             |          ],
             |          schema: {
             |            [`extensions.cloud-apim_extensions_eventbrokers.eventsstudio.enabled`]: { type: 'bool', props: { label: 'Events Studio enabled', help: 'Expose the Events Studio console at /extensions/cloud-apim/events-studio' } },
             |            [`extensions.cloud-apim_extensions_eventbrokers.eventsstudio.domain`]: { type: 'string', props: { label: 'Workspaces domain', placeholder: '${env.domain}', help: 'The domain the event APIs of the workspaces are exposed on' } },
             |            [`extensions.cloud-apim_extensions_eventbrokers.eventsstudio.exposure`]: { type: 'select', props: { label: 'Workspaces exposure', possibleValues: [{ label: 'Subdomain (<workspace>.<domain>)', value: 'subdomain' }, { label: 'Path (<domain>/<workspace>)', value: 'path' }] } },
             |            [`extensions.cloud-apim_extensions_eventbrokers.eventsstudio.public_scheme`]: { type: 'select', props: { label: 'Public scheme', possibleValues: [{ label: 'https', value: 'https' }, { label: 'http', value: 'http' }] } },
             |            [`extensions.cloud-apim_extensions_eventbrokers.eventsstudio.public_port`]: { type: 'number', props: { label: 'Public port', help: 'The port in the urls of the workspaces. Empty: the port otoroshi is exposed on' } },
             |            [`extensions.cloud-apim_extensions_eventbrokers.eventsstudio.default_throttling_quota`]: { type: 'number', props: { label: 'Default api key throttling quota', placeholder: '10000000' } },
             |            [`extensions.cloud-apim_extensions_eventbrokers.eventsstudio.default_daily_quota`]: { type: 'number', props: { label: 'Default api key daily quota', placeholder: '10000000' } },
             |            [`extensions.cloud-apim_extensions_eventbrokers.eventsstudio.default_monthly_quota`]: { type: 'number', props: { label: 'Default api key monthly quota', placeholder: '10000000' } },
             |          }
             |        }
             |      ],
             |      routes: [
             |        {
             |          path: '/extensions/cloud-apim/events-studio',
             |          component: (props) => {
             |            window.location.href = '/extensions/cloud-apim/events-studio';
             |            return null;
             |          }
             |        },
             |        {
             |          path: '/extensions/cloud-apim/event-brokers/webhooks/:taction/:titem',
             |          component: (props) => {
             |            return React.createElement(EventBrokerWebhooksPage, props, null)
             |          }
             |        },
             |        {
             |          path: '/extensions/cloud-apim/event-brokers/webhooks/:taction',
             |          component: (props) => {
             |            return React.createElement(EventBrokerWebhooksPage, props, null)
             |          }
             |        },
             |        {
             |          path: '/extensions/cloud-apim/event-brokers/webhooks',
             |          component: (props) => {
             |            return React.createElement(EventBrokerWebhooksPage, props, null)
             |          }
             |        },
             |        {
             |          path: '/extensions/cloud-apim/event-brokers/connections/:taction/:titem',
             |          component: (props) => {
             |            return React.createElement(EventBrokerConnectionsPage, props, null)
             |          }
             |        },
             |        {
             |          path: '/extensions/cloud-apim/event-brokers/connections/:taction',
             |          component: (props) => {
             |            return React.createElement(EventBrokerConnectionsPage, props, null)
             |          }
             |        },
             |        {
             |          path: '/extensions/cloud-apim/event-brokers/connections',
             |          component: (props) => {
             |            return React.createElement(EventBrokerConnectionsPage, props, null)
             |          }
             |        }
             |      ]
             |    }
             |  });
             |})();
             |""".stripMargin).as("application/javascript").vfuture
      }
    )
  )

  override def syncStates(): Future[Unit] = {
    given ec: ExecutionContext = env.otoroshiExecutionContext
    given ev: Env              = env
    for {
      connections <- datastores.eventBrokerConnectionDatastore.findAllAndFillSecrets()
      webhooks    <- datastores.eventBrokerWebhookDatastore.findAllAndFillSecrets()
    } yield {
      states.updateConnections(connections)
      states.updateWebhooks(webhooks)
      this.connections.sync(connections)
      this.webhooks.sync(webhooks)
      this.replies.sync(connections.map(_.id).toSet)
      DashboardSeeding.seedIfMissing(EventBrokersDashboards.all)
      ()
    }
  }

  override def analyticsQueries(): Seq[otoroshi.next.analytics.queries.AnalyticsQuery] = EventBrokersQueries.all

  // without them, the traffic reports and the connection events reach the exporters, never a table the
  // queries read
  override def analyticsProjections(): Seq[otoroshi.next.analytics.exporter.AnalyticsProjection] =
    Seq(EventBrokersTrafficProjection, EventBrokersConnectionsProjection)

  override def entities(): Seq[AdminExtensionEntity[EntityLocationSupport]] = {
    Seq(
      AdminExtensionEntity(EventBrokerConnection.resource(env, datastores, states)),
      AdminExtensionEntity(EventBrokerWebhook.resource(env, datastores, states)),
    )
  }
}
