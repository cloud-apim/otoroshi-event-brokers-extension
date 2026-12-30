package com.cloud.apim.otoroshi.extensions.eventbrokers.studio

import com.cloud.apim.otoroshi.extensions.eventbrokers.{ConnectionManager, ConnectionTryout}
import com.cloud.apim.otoroshi.extensions.eventbrokers.analytics.EventBrokersQueries
import com.cloud.apim.otoroshi.extensions.eventbrokers.entities.EventBrokerConnectionKind
import com.cloud.apim.otoroshi.extensions.eventbrokers.plugins.{ChannelOperation, EventBrokerPluginConfig, EventsGatewayConfig, GatewayAsyncApi, GatewayChannel, Scopes}
import otoroshi.models.{EntityLocation, TenantId}
import otoroshi.next.analytics.queries.{AnalyticsRuntime, Filters}
import otoroshi.next.extensions.*
import otoroshi.next.models.NgRoute
import otoroshi.utils.syntax.implicits.*
import otoroshi_plugins.com.cloud.apim.otoroshi.extensions.eventbrokers.EventBrokersExtension
import play.api.Logger
import play.api.libs.json.*
import play.api.mvc.{Result, Results}

import java.time.{Instant, LocalDate, ZoneOffset}
import scala.concurrent.Future
import scala.util.Try

/**
 * The admin api of Events Studio, scoped by workspace, served under
 * `/api/extensions/cloud-apim/extensions/event-brokers/studio`. It is the only writer of the studio: the front
 * calls it (through `/bo/api/proxy`, with the rights of the signed-in user) and never builds an entity itself.
 *
 * A workspace is a team and a route, tagged `events_studio_workspace`: what it owns is tagged the same way
 * (connections, api keys, webhooks), its channels are the config of the events gateway of its route, and a
 * connection it does not own may be named by its channels (shared). Every entity read or written is checked
 * against the rights of the caller, the way the generic admin api checks them.
 */
class EventsStudioApi(env: otoroshi.env.Env, ext: EventBrokersExtension) extends StudioApiBase(env) {

  import EventsStudioNames.*
  import StudioApiError.*
  import StudioForm.*

  override protected val logger: Logger           = Logger("cloud-apim-events-studio-api")
  override val apiPath: String                    = AdminApiPath
  override protected def auditLabel: String       = "Events Studio api"
  override protected def metaWorkspaceKey: String = MetaWorkspace

  private val IpAllowPlugin        = "cp:otoroshi.next.plugins.IpAddressAllowedList"
  private val IpBlockPlugin        = "cp:otoroshi.next.plugins.IpAddressBlockList"
  private val ConsumerPresetPlugin = "cp:otoroshi.next.plugins.MandatoryConsumerPreset"
  private val CorsPlugin           = "cp:otoroshi.next.plugins.Cors"

  private val MetaChannel = "events_studio_channel"

  private def workspaceMetadata(wsId: String, kind: String, extra: (String, String)*): JsObject =
    Json.obj(MetaFlag -> "true", MetaWorkspace -> wsId, MetaKind -> kind) ++ JsObject(extra.map((k, v) => k -> JsString(v)))

  // -----------------------------------------------------------------------------------------------
  // workspaces
  // -----------------------------------------------------------------------------------------------

  private final case class Workspace(id: String, route: JsObject) {
    def location: JsObject              = route.select("_loc").asOpt[JsObject].getOrElse(Json.obj("tenant" -> "default", "teams" -> Json.arr(teamIdOf(id))))
    def tenant: String                  = location.select("tenant").asOptString.getOrElse("default")
    def gateway: EventsGatewayConfig    =
      findPlugin(route, GatewayPlugin).flatMap(p => EventsGatewayConfig.format.reads(objOf(p.select("config"))).asOpt).getOrElse(EventsGatewayConfig.default)
    def channel(name: String): Option[GatewayChannel] = gateway.channels.find(_.name == name)
  }

  private def isWorkspaceRoute(route: JsObject): Boolean = metaOf(route, MetaKind).contains("workspace")

  private def workspace(wsId: String)(using call: StudioApiRequest): Future[Workspace] = Routes.get(routeIdOf(wsId)).flatMap {
    case Some(route) if metaOf(route, MetaWorkspace).contains(wsId) => Workspace(wsId, route).vfuture
    case _                                                          => Future.failed(notFound("workspace not found"))
  }

  private def withWorkspace(f: Workspace => Future[Result])(using r: StudioApiRequest): Future[Result] = workspace(r.param("id")).flatMap(f)

  private def writable(ws: Workspace)(using call: StudioApiRequest): Unit =
    if (!call.canUserWriteJson(ws.route)) throw forbidden("you cannot change this workspace")

  // the location of the entities of a new workspace: its team, and for a caller who is not an admin of the tenant,
  // the teams it can write there, so it still sees what it creates
  private def locationOf(wsId: String, tenant: String)(using call: StudioApiRequest): JsObject = {
    val teams = call.backOfficeUser match {
      case Right(Some(user)) if !(user.rights.superAdmin || user.rights.tenantAdmin(TenantId(tenant))) =>
        user.rights.rights.filter(r => r.tenant.value == "*" || r.tenant.value == tenant).flatMap(_.teams).filter(t => t.canWrite && !t.value.startsWith("*")).map(_.value)
      case _                                                                                            => Seq.empty
    }
    Json.obj("tenant" -> tenant, "teams" -> (teamIdOf(wsId) +: teams).distinct)
  }

  private def canCreateWorkspaceIn(tenant: String)(using call: StudioApiRequest): Boolean = {
    val there = call.inTenant(tenant)
    Teams.canWrite(Json.obj("id" -> teamIdOf("probe"), "tenant" -> tenant, "_loc" -> locationOf("probe", tenant)(using there)))(using there)
  }

  private def organizations()(using call: StudioApiRequest): Future[Seq[JsObject]] =
    env.datastores.tenantDataStore.findAll().map { tenants =>
      tenants.filter(t => canCreateWorkspaceIn(t.id.value)).sortBy(_.name.toLowerCase).map(t => Json.obj("id" -> t.id.value, "name" -> t.name))
    }

  private def exposureFor(slug: String, config: EventsStudioConfig): String =
    if (config.exposure == "path") s"${config.domain(env)}/$slug" else s"$slug.${config.domain(env)}"

  private def domainOf(route: JsObject): String = route.select("frontend").select("domains").asOpt[Seq[String]].flatMap(_.headOption).getOrElse("")

  private def baseUrlOf(route: JsObject, config: EventsStudioConfig): String = {
    val domain       = domainOf(route)
    val idx          = domain.indexOf('/')
    val (host, path) = if (idx > -1) (domain.substring(0, idx), domain.substring(idx)) else (domain, "")
    s"${config.publicScheme(env)}://$host${config.publicPort(env)}$path"
  }

  private def slugOf(route: JsObject, config: EventsStudioConfig): String = {
    val domain = domainOf(route)
    if (config.exposure == "path") domain.split("/").lift(1).getOrElse("") else domain.split("/").headOption.getOrElse("").split("\\.").headOption.getOrElse("")
  }

  private def ipAddressesOf(route: JsObject, plugin: String): Seq[String] =
    findPlugin(route, plugin).map(p => stringsOf(p.select("config").select("addresses"))).getOrElse(Seq.empty)

  private def setIpAddresses(route: JsObject, plugin: String, addresses: Seq[String]): JsObject =
    updatePlugin(route, plugin)(p => p ++ Json.obj("config" -> (objOf(p.select("config")) ++ Json.obj("addresses" -> addresses)), "enabled" -> addresses.nonEmpty))

  private def corsOriginOf(route: JsObject): Option[String] =
    findPlugin(route, CorsPlugin).filter(_.select("enabled").asOpt[Boolean].contains(true)).flatMap(_.select("config").select("allow_origin").asOptString)

  private def keysRequired(route: JsObject): Boolean = findPlugin(route, ConsumerPresetPlugin).forall(_.select("enabled").asOpt[Boolean].getOrElse(true))

  // what the caller can do on a workspace (see ui/events-studio/src/core/ops.js): who reads its route reads it
  // and its activity, who writes it does everything else
  private val readPermissions  = Seq("workspace:read", "config:read", "activity:read", "console:read")
  private val writePermissions = readPermissions ++ Seq("config:write", "console:write", "keys:manage", "workspace:delete")

  private def permissionsOn(route: JsObject)(using call: StudioApiRequest): Seq[String] =
    if (call.canUserWriteJson(route)) writePermissions else if (call.canUserReadJson(route)) readPermissions else Seq.empty

  private def workspaceJson(route: JsObject, config: EventsStudioConfig)(using call: StudioApiRequest): JsObject = {
    val wsId     = metaOf(route, MetaWorkspace).getOrElse("")
    val channels = Workspace(wsId, route).gateway.channels
    Json.obj(
      "id"          -> wsId,
      "name"        -> route.select("name").asOptString.getOrElse(wsId),
      "description" -> route.select("description").asOptString.getOrElse(""),
      "enabled"     -> route.select("enabled").asOptBoolean.getOrElse(true),
      "slug"        -> slugOf(route, config),
      "base_url"    -> baseUrlOf(route, config),
      "tenant"      -> route.select("_loc").select("tenant").asOptString.getOrElse("default"),
      "route_id"    -> routeIdOf(wsId),
      "team_id"     -> teamIdOf(wsId),
      "channels"    -> channels.size,
      "permissions" -> permissionsOn(route),
      "settings"    -> Json.obj(
        "keys_required"        -> keysRequired(route),
        "cors_origin"          -> optString(corsOriginOf(route)),
        "allowed_ip_addresses" -> ipAddressesOf(route, IpAllowPlugin),
        "blocked_ip_addresses" -> ipAddressesOf(route, IpBlockPlugin)
      )
    )
  }

  private def workspaces()(using call: StudioApiRequest): Future[Seq[JsObject]] = {
    val config = EventsStudioConfig.current(env)
    Routes.all().map(_.filter(isWorkspaceRoute).map(r => workspaceJson(r, config)).sortBy(_.select("name").asOptString.getOrElse("").toLowerCase))
  }

  /** a slug may not take a domain any route of the gateway answers on already */
  private def slugTaken(domain: String, except: Option[String]): Future[Boolean] =
    Routes.everything().map(_.exists(r => !except.contains(r.select("id").asOptString.getOrElse("")) && stringsOf(r.select("frontend").select("domains")).exists(d => d.stripSuffix("/") == domain)))

  private def createWorkspace(form: JsObject)(using call: StudioApiRequest): Future[JsObject] =
    string(form, "organization").map(_.trim).filter(_.nonEmpty) match {
      case None               => createWorkspaceHere(form)
      case Some(organization) =>
        env.datastores.tenantDataStore.findById(organization).flatMap {
          case None                                           => Future.failed(badRequest(s"the organization '$organization' does not exist"))
          case Some(_) if !canCreateWorkspaceIn(organization) => Future.failed(forbidden(s"you cannot create a workspace in the organization '$organization'"))
          case Some(_)                                        => createWorkspaceHere(form)(using call.inTenant(organization))
        }
    }

  private def createWorkspaceHere(form: JsObject)(using call: StudioApiRequest): Future[JsObject] = {
    val config      = EventsStudioConfig.current(env)
    val name        = string(form, "name").map(_.trim).filter(_.nonEmpty).getOrElse(throw badRequest("'name' is required"))
    val description = string(form, "description").getOrElse("")
    val wsId        = randomId(12)
    val slug        = Some(slugify(string(form, "slug").filter(_.trim.nonEmpty).getOrElse(name))).filter(_.nonEmpty).getOrElse(wsId)
    val tenant      = call.currentTenant.value
    val location    = locationOf(wsId, tenant)
    val domain      = exposureFor(slug, config)
    slugTaken(domain, None).flatMap {
      case true  => Future.failed(conflict(s"a route already answers on '$domain'"))
      case false =>
        Teams
          .create(
            Json.obj(
              "_loc"        -> location,
              "id"          -> teamIdOf(wsId),
              "tenant"      -> tenant,
              "name"        -> s"Events Studio - $name",
              "description" -> description,
              "tags"        -> Json.arr(),
              "metadata"    -> workspaceMetadata(wsId, "team")
            )
          )
          .flatMap { _ =>
            val template = Routes.template()
            val backend  = objOf(template.select("backend"))
            val route    = template ++ Json.obj(
              "_loc"             -> location,
              "id"               -> routeIdOf(wsId),
              "name"             -> name,
              "description"      -> description,
              "tags"             -> Json.arr(),
              "metadata"         -> workspaceMetadata(wsId, "workspace"),
              "enabled"          -> true,
              "debug_flow"       -> false,
              "capture"          -> false,
              "export_reporting" -> false,
              "groups"           -> Json.arr("default"),
              "frontend"         -> (objOf(template.select("frontend")) ++ Json.obj("domains" -> Json.arr(domain), "strip_path" -> true, "exact" -> false)),
              "backend"          -> (backend ++ Json.obj(
                // never called: the events gateway answers every call
                "targets"        -> Json.arr(
                  Json.obj(
                    "id"         -> "target_1",
                    "hostname"   -> "request.otoroshi.io",
                    "port"       -> 443,
                    "tls"        -> true,
                    "weight"     -> 1,
                    "backup"     -> false,
                    "predicate"  -> Json.obj("type" -> "AlwaysMatch"),
                    "protocol"   -> "HTTP/1.1",
                    "ip_address" -> JsNull,
                    "tls_config" -> Json.obj("certs" -> Json.arr(), "trusted_certs" -> Json.arr(), "enabled" -> false, "loose" -> false, "trust_all" -> false)
                  )
                ),
                "root"           -> "/",
                "rewrite"        -> false,
                "load_balancing" -> Json.obj("type" -> "RoundRobin"),
                // consumers stream for a long time
                "client"         -> (objOf(backend.select("client")) ++ Json.obj(
                  "call_timeout"            -> 30000,
                  "call_and_stream_timeout" -> 86400000,
                  "global_timeout"          -> 86400000,
                  "idle_timeout"            -> 86400000
                ))
              )),
              "plugins"          -> Json.arr(
                pluginInstance(IpAllowPlugin, Json.obj("addresses" -> Json.arr()), Json.obj("validate_access" -> 0), enabled = false),
                pluginInstance(IpBlockPlugin, Json.obj("addresses" -> Json.arr()), Json.obj("validate_access" -> 1), enabled = false),
                pluginInstance(CorsPlugin, Json.obj("allow_origin" -> "*", "allow_credentials" -> false, "allow_methods" -> Json.arr("GET", "POST"), "allow_headers" -> Json.arr("Authorization", "Content-Type", "Last-Event-ID"), "expose_headers" -> Json.arr()), Json.obj("pre_route" -> 0, "transform_request" -> 0), enabled = false),
                pluginInstance(ConsumerPresetPlugin, Json.obj("ref" -> JsNull, "tags" -> Json.arr(consumerTagOf(wsId)))),
                pluginInstance(GatewayPlugin, EventsGatewayConfig.default.json.as[JsObject])
              )
            )
            Routes
              .create(route)
              .recoverWith { case e: Throwable => Teams.delete(teamIdOf(wsId)).recover { case _ => () }.flatMap(_ => Future.failed(e)) }
              .map(created => workspaceJson(created, config))
          }
    }
  }

  private def updateWorkspaceRoute(ws: Workspace)(mutate: JsObject => JsObject)(using call: StudioApiRequest): Future[JsObject] = {
    writable(ws)
    Routes.update(mutate(ws.route))
  }

  private def updateWorkspace(ws: Workspace, form: JsObject)(using call: StudioApiRequest): Future[JsObject] = {
    val config      = EventsStudioConfig.current(env)
    val current     = workspaceJson(ws.route, config)
    val name        = string(form, "name").getOrElse(current.select("name").asString).trim
    if (name.isEmpty) throw badRequest("'name' cannot be empty")
    val description = if (has(form, "description")) string(form, "description").getOrElse("") else current.select("description").asString
    val currentSlug = slugOf(ws.route, config)
    val slug        = Some(slugify(string(form, "slug").getOrElse(currentSlug))).filter(_.nonEmpty).getOrElse(currentSlug)
    val domain      = exposureFor(slug, config)
    val allowed     = strings(form, "allowed_ip_addresses").getOrElse(ipAddressesOf(ws.route, IpAllowPlugin)).map(_.trim).filter(_.nonEmpty)
    val blocked     = strings(form, "blocked_ip_addresses").getOrElse(ipAddressesOf(ws.route, IpBlockPlugin)).map(_.trim).filter(_.nonEmpty)
    val cors        = if (has(form, "cors_origin")) string(form, "cors_origin").map(_.trim).filter(_.nonEmpty) else corsOriginOf(ws.route)
    val required    = boolean(form, "keys_required").getOrElse(keysRequired(ws.route))
    for {
      taken <- if (slug == currentSlug) false.vfuture else slugTaken(domain, Some(routeIdOf(ws.id)))
      _      = if (taken) throw conflict(s"a route already answers on '$domain'")
      route <- updateWorkspaceRoute(ws) { r =>
                 val updated = r ++ Json.obj(
                   "name"        -> name,
                   "description" -> description,
                   "enabled"     -> boolean(form, "enabled").getOrElse(current.select("enabled").as[Boolean]),
                   "frontend"    -> (objOf(r.select("frontend")) ++ Json.obj("domains" -> Json.arr(domain)))
                 )
                 val withCors = updatePlugin(updated, CorsPlugin)(p => p ++ Json.obj("enabled" -> cors.isDefined, "config" -> (objOf(p.select("config")) ++ Json.obj("allow_origin" -> cors.getOrElse("*")))))
                 val withKeys = updatePlugin(withCors, ConsumerPresetPlugin)(p => p ++ Json.obj("enabled" -> required))
                 setIpAddresses(setIpAddresses(withKeys, IpAllowPlugin, allowed), IpBlockPlugin, blocked)
               }
      team  <- Teams.get(teamIdOf(ws.id)).recover { case _ => None }
      _     <- team match {
                 case None    => ().vfuture
                 case Some(t) => Teams.update(t ++ Json.obj("name" -> s"Events Studio - $name", "description" -> description))
               }
    } yield workspaceJson(route, config)
  }

  private def deleteWorkspace(ws: Workspace)(using call: StudioApiRequest): Future[Unit] = {
    writable(ws)
    for {
      // the route first: nothing is served while the rest goes
      _ <- Routes.delete(routeIdOf(ws.id)).recover { case _ => () }
      _ <- sequentially(Seq(Webhooks, Apikeys, Connections))(kind => kind.list(ws.id).flatMap(items => Future.sequence(items.map(item => kind.delete(kind.idOf(item))))))
      _ <- Teams.delete(teamIdOf(ws.id)).recover { case _ => () }
    } yield ()
  }

  // -----------------------------------------------------------------------------------------------
  // connections (brokers): owned by the workspace, or shared (named by its channels, never changed here)
  // -----------------------------------------------------------------------------------------------

  private def owns(ws: Workspace, connection: JsObject): Boolean = metaOf(connection, MetaWorkspace).contains(ws.id)

  private def usedBy(ws: Workspace, connectionId: String): Seq[String] = ws.gateway.channels.filter(_.binding.ref == connectionId).map(_.name)

  private def statusOf(id: String): JsObject =
    ext.connections.statusJson(id).map(_ ++ Json.obj("traffic" -> ext.traffic.connectionJson(id))).getOrElse(Json.obj("state" -> "unknown"))

  private def connectionJson(ws: Workspace, connection: JsObject): JsObject = {
    val id     = Connections.idOf(connection)
    val owned  = owns(ws, connection)
    val common = Json.obj(
      "id"          -> id,
      "name"        -> connection.select("name").asOptString.getOrElse(id),
      "description" -> connection.select("description").asOptString.getOrElse(""),
      "broker"      -> connection.select("broker").asOptString.orElse(connection.select("kind").asOptString).getOrElse("kafka"),
      "owned"       -> owned,
      "used_by"     -> usedBy(ws, id),
      "status"      -> statusOf(id)
    )
    // what a shared connection holds is the business of who owns it
    if (owned) common ++ Json.obj("settings" -> objOf(connection.select("settings"))) else common
  }

  /** what the workspace owns, then the shared connections its channels name */
  private def workspaceConnections(ws: Workspace)(using call: StudioApiRequest): Future[Seq[JsObject]] =
    for {
      owned  <- Connections.list(ws.id)
      shared <- Future.sequence(ws.gateway.channels.map(_.binding.ref).distinct.filterNot(id => owned.exists(o => Connections.idOf(o) == id)).map(Connections.get))
    } yield owned ++ shared.flatten

  /** the connections a channel or a webhook may name: the workspace's, and the readable ones of its tenant no workspace owns */
  private def availableConnections(ws: Workspace)(using call: StudioApiRequest): Future[Seq[JsObject]] =
    Connections.all().map(_.filter(c => (owns(ws, c) || metaOf(c, MetaWorkspace).isEmpty) && ConnectionManager.reachable(EntityLocation.readFromKey(c), EntityLocation.readFromKey(ws.route))))

  private def workspaceConnection(ws: Workspace, id: String)(using call: StudioApiRequest): Future[JsObject] =
    workspaceConnections(ws).map(_.find(c => Connections.idOf(c) == id).getOrElse(throw notFound("connection not found")))

  private def ownedConnection(ws: Workspace, id: String)(using call: StudioApiRequest): Future[JsObject] =
    workspaceConnection(ws, id).map { c =>
      if (!owns(ws, c)) throw forbidden("a shared connection is changed where it is owned, not from a workspace")
      c
    }

  private def saveConnection(ws: Workspace, form: JsObject, existing: Option[JsObject])(using call: StudioApiRequest): Future[JsObject] = {
    writable(ws)
    val broker   = existing
      .flatMap(_.select("broker").asOptString)
      .orElse(string(form, "broker"))
      .getOrElse(throw badRequest("'broker' is required: kafka, rabbitmq, pulsar, redis, mqtt or artemis"))
    if (EventBrokerConnectionKind(broker).isEmpty) throw badRequest(s"unknown broker '$broker'")
    val base     = existing.getOrElse(Connections.template(Map("broker" -> broker)))
    val name     = string(form, "name").orElse(existing.flatMap(_.select("name").asOptString)).map(_.trim).filter(_.nonEmpty).getOrElse(throw badRequest("'name' is required"))
    val entity   = base ++ Json.obj(
      "_loc"        -> existing.flatMap(_.select("_loc").asOpt[JsObject]).getOrElse(ws.location).as[JsObject],
      "name"        -> name,
      "description" -> (if (has(form, "description")) string(form, "description").getOrElse("") else base.select("description").asOptString.getOrElse("")),
      "broker"      -> broker,
      "settings"    -> obj(form, "settings").getOrElse(objOf(base.select("settings"))),
      "metadata"    -> (objOf(base.select("metadata")) ++ workspaceMetadata(ws.id, "connection"))
    )
    (if (existing.isDefined) Connections.update(entity) else Connections.create(entity)).map(saved => connectionJson(ws, saved))
  }

  private def deleteConnection(ws: Workspace, id: String)(using call: StudioApiRequest): Future[Unit] = {
    writable(ws)
    for {
      _        <- ownedConnection(ws, id)
      _         = if (usedBy(ws, id).nonEmpty) throw conflict(s"the channels ${usedBy(ws, id).mkString(", ")} use this connection")
      webhooks <- Webhooks.list(ws.id)
      _         = if (webhooks.exists(w => w.select("connection").asOptString.contains(id) || deadLettersOf(w).contains(id))) throw conflict("a webhook uses this connection")
      _        <- Connections.delete(id)
    } yield ()
  }

  // -----------------------------------------------------------------------------------------------
  // channels: the config of the events gateway of the route
  // -----------------------------------------------------------------------------------------------

  private def channelJson(ws: Workspace, channel: GatewayChannel, config: EventsStudioConfig): JsObject = {
    val base = baseUrlOf(ws.route, config)
    channel.json ++ Json.obj(
      "connection" -> channel.binding.ref,
      "endpoints"  -> Json.obj(
        "events"  -> s"$base/channels/${channel.name}/events",
        "ws"      -> s"${base.replaceFirst("^http", "ws")}/channels/${channel.name}/ws",
        "request" -> s"$base/channels/${channel.name}/request"
      ),
      "traffic"    -> (ext.traffic.json \ "channels" \ s"${routeIdOf(ws.id)}/${channel.name}").asOpt[JsObject].getOrElse(Json.obj())
    )
  }

  private def channelFrom(form: JsObject, existing: Option[GatewayChannel]): GatewayChannel = {
    val prev       = existing.getOrElse(GatewayChannel(""))
    val name       = string(form, "name").map(_.trim).getOrElse(prev.name)
    if (!GatewayChannel.validName(name)) throw badRequest("'name' is letters, digits, '.', '_', '~' and '-', at most 128 of them, not starting with a sign")
    val operations = strings(form, "operations").map(_.map(o => ChannelOperation(o).getOrElse(throw badRequest(s"unknown operation '$o': publish, subscribe or request"))).distinct).getOrElse(prev.operations)
    if (operations.isEmpty) throw badRequest("a channel offers at least one operation")
    val options    = obj(form, "options").map(_.value.toMap.map { (k, v) =>
      k -> (v match {
        case JsString(s) => s
        case JsNull      => ""
        case other       => other.toString
      })
    }.filter(_._2.nonEmpty)).getOrElse(prev.binding.options)
    val ref        = string(form, "connection").getOrElse(prev.binding.ref)
    if (ref.isEmpty) throw badRequest("'connection' is required")
    GatewayChannel(
      name = name,
      description = if (has(form, "description")) string(form, "description").getOrElse("") else prev.description,
      enabled = boolean(form, "enabled").getOrElse(prev.enabled),
      operations = operations,
      binding = EventBrokerPluginConfig(
        ref = ref,
        options = options,
        allowedOverrides = strings(form, "allowed_overrides").map(_.map(_.trim).filter(_.nonEmpty)).getOrElse(prev.binding.allowedOverrides),
        allowedTopics = strings(form, "allowed_topics").map(_.map(_.trim).filter(_.nonEmpty)).getOrElse(prev.binding.allowedTopics),
        includeHeaders = boolean(form, "include_headers").getOrElse(prev.binding.includeHeaders),
        includeQuery = boolean(form, "include_query").getOrElse(prev.binding.includeQuery)
      )
    )
  }

  private def saveChannels(ws: Workspace, channels: Seq[GatewayChannel])(using call: StudioApiRequest): Future[Workspace] =
    updateWorkspaceRoute(ws)(r => updatePlugin(r, GatewayPlugin)(p => p ++ Json.obj("config" -> EventsGatewayConfig(channels).json))).map(route => Workspace(ws.id, route))

  private def saveChannel(ws: Workspace, form: JsObject, existingName: Option[String])(using call: StudioApiRequest): Future[JsObject] = {
    writable(ws)
    val existing = existingName.map(n => ws.channel(n).getOrElse(throw notFound("channel not found")))
    val channel  = channelFrom(form, existing)
    if (ws.gateway.channels.exists(c => c.name == channel.name && !existingName.contains(c.name))) throw conflict(s"the workspace already has a channel '${channel.name}'")
    for {
      available <- availableConnections(ws)
      _          = if (!available.exists(c => Connections.idOf(c) == channel.binding.ref) && !existing.exists(_.binding.ref == channel.binding.ref))
                     throw badRequest(s"no connection '${channel.binding.ref}' this workspace may use")
      channels   = existing match {
                     case None    => ws.gateway.channels :+ channel
                     case Some(e) => ws.gateway.channels.map(c => if (c.name == e.name) channel else c)
                   }
      saved     <- saveChannels(ws, channels)
    } yield channelJson(saved, channel, EventsStudioConfig.current(env))
  }

  private def deleteChannel(ws: Workspace, name: String)(using call: StudioApiRequest): Future[Unit] = {
    writable(ws)
    if (ws.channel(name).isEmpty) throw notFound("channel not found")
    Webhooks.list(ws.id).flatMap { webhooks =>
      if (webhooks.exists(w => metaOf(w, MetaChannel).contains(name))) throw conflict("a webhook reads this channel")
      saveChannels(ws, ws.gateway.channels.filterNot(_.name == name)).map(_ => ())
    }
  }

  // -----------------------------------------------------------------------------------------------
  // api keys
  // -----------------------------------------------------------------------------------------------

  private def validUntilOf(apikey: JsValue): Option[Long] = apikey.select("validUntil").asOpt[Long]

  private def validUntilFrom(form: JsObject): Option[Long] = form.value.get("valid_until") match {
    case None | Some(JsNull)                 => None
    case Some(JsNumber(n))                   => Some(n.toLong)
    case Some(JsString(s)) if s.trim.isEmpty => None
    case Some(JsString(s))                   =>
      Some(
        Try(Instant.parse(s.trim).toEpochMilli)
          .orElse(Try(LocalDate.parse(s.trim).plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant.toEpochMilli - 1))
          .getOrElse(throw badRequest("'valid_until' must be an ISO-8601 date, like 2027-01-31 or 2027-01-31T18:00:00Z"))
      )
    case Some(_)                             => throw badRequest("'valid_until' must be an ISO-8601 date or null")
  }

  private def scopesOf(apikey: JsValue): Option[Seq[String]] =
    metaOf(apikey, Scopes.MetadataKey).map(_.split("[\\s,]+").toSeq.map(_.trim).filter(_.nonEmpty))

  private val ScopePattern = "^[A-Za-z0-9*][A-Za-z0-9._~*-]{0,127}(:(publish|subscribe|request|\\*))?$".r

  /**
   * A key as the studio shows it: callers send its bearer (`Authorization: Bearer otoapk_<client id>_<signature>`).
   * The secret part is only given when the key is created, when its secret is reset, and when someone who manages
   * the keys reveals it; the client secret itself never leaves.
   */
  private def apikeyJson(apikey: JsObject, withBearer: Boolean = false): JsObject = {
    val clientId = apikey.select("clientId").asString
    Json.obj(
      "client_id"     -> clientId,
      // what is not secret in the bearer
      "bearer_prefix" -> s"otoapk_${clientId}_",
      "name"          -> apikey.select("clientName").asOptString.getOrElse(clientId),
      "description"   -> apikey.select("description").asOptString.getOrElse(""),
      "enabled"       -> apikey.select("enabled").asOptBoolean.getOrElse(true),
      "valid_until"   -> validUntilOf(apikey).map(v => JsString(Instant.ofEpochMilli(v).toString)).getOrElse(JsNull).as[JsValue],
      "expired"       -> validUntilOf(apikey).exists(_ <= System.currentTimeMillis()),
      // null: every channel and operation
      "scopes"        -> scopesOf(apikey).map(s => Json.toJson(s)).getOrElse(JsNull).as[JsValue],
      // the quotas of the danger zone, or quotas of its own
      "uses_workspace_quotas" -> usesWorkspaceQuotas(apikey),
      "quotas"        -> Json.obj(
        "throttling_quota" -> apikey.select("throttlingQuota").asOpt[JsValue].getOrElse(JsNull).as[JsValue],
        "daily_quota"      -> apikey.select("dailyQuota").asOpt[JsValue].getOrElse(JsNull).as[JsValue],
        "monthly_quota"    -> apikey.select("monthlyQuota").asOpt[JsValue].getOrElse(JsNull).as[JsValue]
      )
    ) ++ (if (withBearer) Json.obj("bearer" -> apikey.select("bearer").asOpt[JsValue].getOrElse(JsNull).as[JsValue]) else Json.obj())
  }

  private def usesWorkspaceQuotas(apikey: JsObject): Boolean = {
    val config = EventsStudioConfig.current(env)
    apikey.select("throttlingQuota").asOpt[Long].contains(config.quota("default_throttling_quota")) &&
    apikey.select("dailyQuota").asOpt[Long].contains(config.quota("default_daily_quota")) &&
    apikey.select("monthlyQuota").asOpt[Long].contains(config.quota("default_monthly_quota"))
  }

  /** the bearer of a key, for who may manage the keys of the workspace: audited */
  private def revealApikey(ws: Workspace, clientId: String)(using call: StudioApiRequest): Future[JsObject] = {
    writable(ws)
    workspaceApikey(ws, clientId).map { key =>
      audit("REVEAL_APIKEY", s"$auditLabel revealed the bearer of an api key", Json.obj("workspace" -> ws.id, "client_id" -> clientId))
      apikeyJson(key, withBearer = true)
    }
  }

  private def workspaceApikey(ws: Workspace, clientId: String)(using call: StudioApiRequest): Future[JsObject] =
    Apikeys.get(clientId).map {
      case Some(k) if metaOf(k, MetaWorkspace).contains(ws.id) => k
      case _                                                    => throw notFound("api key not found")
    }

  private def saveApikey(ws: Workspace, form: JsObject, existing: Option[JsObject])(using call: StudioApiRequest): Future[JsObject] = {
    writable(ws)
    val config   = EventsStudioConfig.current(env)
    val prev     = existing.getOrElse(Json.obj())
    val name     = string(form, "name").getOrElse(prev.select("clientName").asOptString.getOrElse("")).trim
    if (name.isEmpty) throw badRequest("'name' is required")
    // `scopes`: a list of `<channel>:<operation>`, null for everything, absent keeps the current ones
    val scopes   = if (has(form, "scopes")) form.value.get("scopes") match {
      case Some(JsNull) => None
      case _            =>
        val values = strings(form, "scopes").getOrElse(Seq.empty).map(_.trim).filter(_.nonEmpty).distinct
        values.find(v => !ScopePattern.matches(v)).foreach(v => throw badRequest(s"'$v' is not a scope: <channel>:<publish|subscribe|request|*>"))
        Some(values)
    } else scopesOf(prev)
    val defaults = (config.quota("default_throttling_quota"), config.quota("default_daily_quota"), config.quota("default_monthly_quota"))
    val current  = existing.map(k => (k.select("throttlingQuota").asOpt[Long].getOrElse(defaults._1), k.select("dailyQuota").asOpt[Long].getOrElse(defaults._2), k.select("monthlyQuota").asOpt[Long].getOrElse(defaults._3)))
    val quotas   = form.value.get("quotas") match {
      case None              => current.getOrElse(defaults)
      case Some(JsNull)      => defaults
      case Some(q: JsObject) =>
        val base = current.getOrElse(defaults)
        (number(q, "throttling_quota").map(_.toLong).getOrElse(base._1), number(q, "daily_quota").map(_.toLong).getOrElse(base._2), number(q, "monthly_quota").map(_.toLong).getOrElse(base._3))
      case Some(_)           => throw badRequest("'quotas' must be an object or null")
    }
    val validUntil = if (has(form, "valid_until")) validUntilFrom(form) else validUntilOf(prev)
    val base       = existing.getOrElse(Apikeys.template())
    val apikey     = (base ++ Json.obj(
      "_loc"               -> prev.select("_loc").asOpt[JsObject].getOrElse(ws.location).as[JsObject],
      "clientName"         -> name,
      "description"        -> (if (has(form, "description")) string(form, "description").getOrElse("") else prev.select("description").asOptString.getOrElse("")),
      "enabled"            -> boolean(form, "enabled").getOrElse(prev.select("enabled").asOptBoolean.getOrElse(true)),
      "validUntil"         -> validUntil.map(v => JsNumber(v)).getOrElse(JsNull).as[JsValue],
      // only the workspace route
      "authorizations"     -> Json.arr(Json.obj("kind" -> "route", "id" -> routeIdOf(ws.id))),
      "authorizedEntities" -> Json.arr(),
      "authorizedGroup"    -> JsNull,
      "tags"               -> (stringsOf(prev.select("tags")) :+ consumerTagOf(ws.id)).distinct,
      "metadata"           -> ((objOf(prev.select("metadata")) - Scopes.MetadataKey) ++ workspaceMetadata(ws.id, "apikey") ++
        JsObject(scopes.map(s => Scopes.MetadataKey -> JsString(s.mkString(" "))).toSeq)),
      "throttlingQuota"    -> quotas._1,
      "dailyQuota"         -> quotas._2,
      "monthlyQuota"       -> quotas._3,
      "readOnly"           -> false,
      "allowClientIdOnly"  -> false
    )) - "bearer"
    for {
      saved <- if (existing.isDefined) Apikeys.update(apikey) else Apikeys.create(apikey)
      fresh <- Apikeys.get(Apikeys.idOf(saved)).map(_.getOrElse(saved))
    } yield apikeyJson(fresh, withBearer = existing.isEmpty)
  }

  private def resetApikeySecret(ws: Workspace, clientId: String)(using call: StudioApiRequest): Future[JsObject] = {
    writable(ws)
    for {
      key     <- workspaceApikey(ws, clientId)
      rotation = objOf(key.select("rotation")) - "nextSecret" - "bearer"
      saved   <- Apikeys.update((key ++ Json.obj("clientSecret" -> randomId(64), "rotation" -> rotation)) - "bearer")
      fresh   <- Apikeys.get(clientId).map(_.getOrElse(saved))
    } yield apikeyJson(fresh, withBearer = true)
  }

  // -----------------------------------------------------------------------------------------------
  // webhooks: the events of a channel pushed to an http endpoint
  // -----------------------------------------------------------------------------------------------

  private def webhookJson(webhook: JsObject): JsObject = {
    webhook - "_loc" - "metadata" - "tags" ++ Json.obj("channel" -> optString(metaOf(webhook, MetaChannel)))
  }

  private def workspaceWebhook(ws: Workspace, id: String)(using call: StudioApiRequest): Future[JsObject] =
    Webhooks.get(id).map {
      case Some(w) if metaOf(w, MetaWorkspace).contains(ws.id) => w
      case _                                                    => throw notFound("webhook not found")
    }

  /** the connection a webhook names for its dead letters: none when they go where it reads */
  private def deadLettersOf(webhook: JsObject): Option[String] =
    objOf(webhook.select("dead_letter")).select("connection").asOptString.map(_.trim).filter(_.nonEmpty)

  private def saveWebhook(ws: Workspace, form: JsObject, existing: Option[JsObject])(using call: StudioApiRequest): Future[JsObject] = {
    writable(ws)
    val prev        = existing.getOrElse(Json.obj())
    val channelName = string(form, "channel").orElse(metaOf(prev, MetaChannel)).getOrElse(throw badRequest("'channel' is required"))
    val channel     = ws.channel(channelName).getOrElse(throw badRequest(s"no channel '$channelName'"))
    val name        = string(form, "name").orElse(prev.select("name").asOptString).map(_.trim).filter(_.nonEmpty).getOrElse(throw badRequest("'name' is required"))
    val base        = existing.getOrElse(Webhooks.template())
    // what the webhook reads: what the channel fixes, and what the form adds (a group of its own by default)
    val extra       = obj(form, "subscription").getOrElse(JsObject(objOf(prev.select("subscription")).fields.filterNot((k, _) => channel.binding.options.contains(k))))
    val subscription = JsObject(channel.binding.options.view.mapValues(JsString.apply).toMap) ++ extra
    val entity      = base ++ Json.obj(
      "_loc"          -> prev.select("_loc").asOpt[JsObject].getOrElse(ws.location).as[JsObject],
      "name"          -> name,
      "description"   -> (if (has(form, "description")) string(form, "description").getOrElse("") else base.select("description").asOptString.getOrElse("")),
      "enabled"       -> boolean(form, "enabled").getOrElse(base.select("enabled").asOptBoolean.getOrElse(true)),
      "connection"    -> channel.binding.ref,
      "subscription"  -> subscription,
      "endpoint"      -> obj(form, "endpoint").map(e => objOf(base.select("endpoint")) ++ e).getOrElse(objOf(base.select("endpoint"))),
      "retry"         -> obj(form, "retry").map(r => objOf(base.select("retry")) ++ r).getOrElse(objOf(base.select("retry"))),
      "max_in_flight" -> number(form, "max_in_flight").map(n => JsNumber(n)).getOrElse(base.select("max_in_flight").asOpt[JsValue].getOrElse(JsNumber(1))).as[JsValue],
      "dead_letter"   -> (if (has(form, "dead_letter")) obj(form, "dead_letter").map(d => d: JsValue).getOrElse(JsNull) else base.select("dead_letter").asOpt[JsValue].getOrElse(JsNull)),
      "metadata"      -> (objOf(base.select("metadata")) ++ workspaceMetadata(ws.id, "webhook", MetaChannel -> channel.name))
    )
    // the connection it reads is the one of its channel; the other one is under the same rule as the ones of the channels
    val dead        = deadLettersOf(entity).filterNot(id => id == channel.binding.ref || deadLettersOf(prev).contains(id))
    for {
      available <- availableConnections(ws)
      _          = dead.filterNot(id => available.exists(c => Connections.idOf(c) == id)).foreach(id => throw badRequest(s"no connection '$id' this workspace may use"))
      saved     <- if (existing.isDefined) Webhooks.update(entity) else Webhooks.create(entity)
    } yield webhookJson(saved)
  }

  // -----------------------------------------------------------------------------------------------
  // activity
  // -----------------------------------------------------------------------------------------------

  // the queries of the platform a workspace may run on its route, besides the ones of the extension
  private val coreQueries = Set(
    "requests_total",
    "errors_total",
    "requests_by_status",
    "requests_by_method",
    "requests_by_apikey",
    "requests_by_country",
    "requests_per_second",
    "error_rate_ts",
    "duration_avg_ts",
    "duration_percentiles_ts",
    "traffic_in_out_ts",
    "requests_by_status_class_ts",
    "response_time_heatmap"
  )
  private val connectionQueries = EventBrokersQueries.Connections.map(_.id).toSet

  private def runQuery(ws: Workspace, form: JsObject)(using call: StudioApiRequest): Future[Result] = {
    val queryId = string(form, "query").getOrElse(throw badRequest("'query' is required"))
    if (!queryId.startsWith("cloudapim_events_") && !coreQueries.contains(queryId)) throw badRequest(s"the query '$queryId' cannot be run on a workspace")
    if (!(env.clusterConfig.mode.isOff || env.clusterConfig.mode.isLeader)) throw notFound("leader-only endpoint")
    workspaceConnections(ws).flatMap { connections =>
      val raw     = obj(form, "filters").getOrElse(Json.obj())
      // the connections have no route: their states are narrowed to the connections of the workspace
      val filters =
        if (connectionQueries.contains(queryId)) Filters.fromJson(raw - "route_id").copy(tenant = None, routeId = None)
        else Filters.fromJson(raw ++ Json.obj("route_id" -> routeIdOf(ws.id))).copy(tenant = Some(ws.tenant))
      val params  = obj(form, "params").getOrElse(Json.obj()) - "route_ids" ++
        (if (connectionQueries.contains(queryId)) Json.obj("connection_ids" -> connections.map(Connections.idOf)) else Json.obj())
      AnalyticsRuntime.executor match {
        case None           => Results.ServiceUnavailable(Json.obj("error" -> "analytics_unavailable", "error_description" -> "the user analytics are not running")).vfuture
        case Some(executor) =>
          executor.run(queryId, filters, params, string(form, "bucket"), boolean(form, "compare").getOrElse(false), boolean(form, "nocache").getOrElse(false)).map {
            case Left(err) if err.contains("no active") => Results.PreconditionFailed(Json.obj("error" -> "precondition_failed", "error_description" -> err))
            case Left(err) if err.startsWith("unknown") => Results.NotFound(Json.obj("error" -> "not_found", "error_description" -> err))
            case Left(err)                             => Results.BadRequest(Json.obj("error" -> "bad_request", "error_description" -> err))
            case Right(res)                            => Results.Ok(res)
          }
      }
    }
  }

  /** what this node sees now: the traffic of the route and of its channels, the state of the connections */
  private def live(ws: Workspace)(using call: StudioApiRequest): Future[JsObject] =
    workspaceConnections(ws).map { connections =>
      val traffic = ext.traffic.json
      val prefix  = s"${routeIdOf(ws.id)}/"
      Json.obj(
        "node"        -> Json.obj("cluster_mode" -> env.clusterConfig.mode.name, "id" -> env.clusterConfig.id),
        "route"       -> (traffic \ "routes" \ routeIdOf(ws.id)).asOpt[JsObject].getOrElse(Json.obj()),
        "channels"    -> JsObject((traffic \ "channels").asOpt[JsObject].getOrElse(Json.obj()).fields.collect { case (k, v) if k.startsWith(prefix) => k.stripPrefix(prefix) -> v }),
        "connections" -> JsArray(connections.map(c => Json.obj("id" -> Connections.idOf(c), "name" -> c.select("name").asOptString.getOrElse(""), "status" -> statusOf(Connections.idOf(c)))))
      )
    }

  private def asyncapi(ws: Workspace): JsObject = {
    val config = EventsStudioConfig.current(env)
    val route  = NgRoute.fmt.reads(ws.route).getOrElse(NgRoute.empty)
    val domain = domainOf(ws.route)
    val idx    = domain.indexOf('/')
    val host   = (if (idx > -1) domain.substring(0, idx) else domain) + config.publicPort(env)
    val prefix = if (idx > -1) domain.substring(idx) else ""
    GatewayAsyncApi.document(route, host, config.publicScheme(env) == "https", prefix, ws.gateway.channels.filter(_.enabled).map(c => c -> c.operations))
  }

  // -----------------------------------------------------------------------------------------------
  // routes
  // -----------------------------------------------------------------------------------------------

  private val features = Seq("workspaces", "connections", "shared-connections", "channels", "apikeys-scopes", "webhooks", "analytics", "live", "asyncapi", "peek")

  val routes: Seq[AdminExtensionAdminApiRoute] = Seq(
    route("GET", "/_info") {
      ok(Json.obj("version" -> version, "features" -> features, "config" -> EventsStudioConfig.current(env).frontendJson(env))).vfuture
    },
    route("GET", "/workspaces")(workspaces().map(all => ok(JsArray(all)))),
    route("POST", "/workspaces", wantsBody = true)(createWorkspace(call.form).map(ws => Results.Created(ws))),
    route("GET", "/organizations")(organizations().map(all => ok(JsArray(all)))),
    route("GET", "/workspaces/:id")(withWorkspace(ws => ok(workspaceJson(ws.route, EventsStudioConfig.current(env))).vfuture)),
    route("PATCH", "/workspaces/:id", wantsBody = true)(withWorkspace(ws => updateWorkspace(ws, call.form).map(ok))),
    route("DELETE", "/workspaces/:id")(withWorkspace(ws => deleteWorkspace(ws).map(_ => Results.NoContent))),

    // connections
    route("GET", "/workspaces/:id/connections")(withWorkspace(ws => workspaceConnections(ws).map(cs => ok(JsArray(cs.map(c => connectionJson(ws, c))))))),
    route("GET", "/workspaces/:id/connections/_available") {
      withWorkspace(ws => availableConnections(ws).map(cs => ok(JsArray(cs.map(c => Json.obj("id" -> Connections.idOf(c), "name" -> c.select("name").asOptString.getOrElse(""), "broker" -> c.select("broker").asOptString.getOrElse(""), "owned" -> owns(ws, c)))))))
    },
    route("GET", "/workspaces/:id/connections/_template") {
      withWorkspace { _ =>
        val broker = call.req.getQueryString("broker").filter(b => EventBrokerConnectionKind(b).isDefined).getOrElse("kafka")
        ok(objOf(Connections.template(Map("broker" -> broker)).select("settings"))).vfuture
      }
    },
    route("POST", "/workspaces/:id/connections", wantsBody = true)(withWorkspace(ws => saveConnection(ws, call.form, None).map(c => Results.Created(c)))),
    route("GET", "/workspaces/:id/connections/:cid")(withWorkspace(ws => workspaceConnection(ws, call.param("cid")).map(c => ok(connectionJson(ws, c))))),
    route("PUT", "/workspaces/:id/connections/:cid", wantsBody = true) {
      withWorkspace(ws => ownedConnection(ws, call.param("cid")).flatMap(c => saveConnection(ws, call.form, Some(c))).map(ok))
    },
    route("DELETE", "/workspaces/:id/connections/:cid")(withWorkspace(ws => deleteConnection(ws, call.param("cid")).map(_ => Results.NoContent))),
    route("GET", "/workspaces/:id/connections/:cid/_lag") {
      withWorkspace(ws => workspaceConnection(ws, call.param("cid")).flatMap(_ => ConnectionTryout.lag(ext.connections, call.param("cid"), call.req)))
    },

    // channels
    route("GET", "/workspaces/:id/channels") {
      withWorkspace(ws => ok(JsArray(ws.gateway.channels.map(c => channelJson(ws, c, EventsStudioConfig.current(env))))).vfuture)
    },
    route("POST", "/workspaces/:id/channels", wantsBody = true)(withWorkspace(ws => saveChannel(ws, call.form, None).map(c => Results.Created(c)))),
    route("GET", "/workspaces/:id/channels/:name") {
      withWorkspace(ws => ok(channelJson(ws, ws.channel(call.param("name")).getOrElse(throw notFound("channel not found")), EventsStudioConfig.current(env))).vfuture)
    },
    route("PUT", "/workspaces/:id/channels/:name", wantsBody = true)(withWorkspace(ws => saveChannel(ws, call.form, Some(call.param("name"))).map(ok))),
    route("DELETE", "/workspaces/:id/channels/:name")(withWorkspace(ws => deleteChannel(ws, call.param("name")).map(_ => Results.NoContent))),
    // what the channel holds, without taking it: nothing acked
    route("GET", "/workspaces/:id/channels/:name/_peek") {
      withWorkspace { ws =>
        val channel = ws.channel(call.param("name")).getOrElse(throw notFound("channel not found"))
        // what does not depend on a caller only: an expression of the options would have nothing to read
        val fixed   = JsObject(channel.binding.options.filterNot(_._2.contains("${")).view.mapValues(JsString.apply).toMap) - "group" - "group_id" - "subscription"
        val take    = call.req.getQueryString("take").flatMap(_.toIntOption).getOrElse(10)
        val within  = call.req.getQueryString("within").flatMap(_.toLongOption).getOrElse(3000L)
        val from    = call.req.getQueryString("from").filter(f => f == "earliest" || f == "latest").map(f => Json.obj("from" -> f)).getOrElse(Json.obj())
        ConnectionTryout.peekWith(ext.connections, channel.binding.ref, fixed ++ from, take, within)
      }
    },

    // api keys
    route("GET", "/workspaces/:id/apikeys") {
      withWorkspace(ws => Apikeys.list(ws.id).map(keys => ok(JsArray(keys.map(k => apikeyJson(k))))))
    },
    route("POST", "/workspaces/:id/apikeys", wantsBody = true)(withWorkspace(ws => saveApikey(ws, call.form, None).map(k => Results.Created(k)))),
    route("GET", "/workspaces/:id/apikeys/:kid")(withWorkspace(ws => workspaceApikey(ws, call.param("kid")).map(k => ok(apikeyJson(k))))),
    route("PUT", "/workspaces/:id/apikeys/:kid", wantsBody = true) {
      withWorkspace(ws => workspaceApikey(ws, call.param("kid")).flatMap(k => saveApikey(ws, call.form, Some(k))).map(ok))
    },
    route("GET", "/workspaces/:id/apikeys/:kid/_reveal")(withWorkspace(ws => revealApikey(ws, call.param("kid")).map(ok))),
    route("POST", "/workspaces/:id/apikeys/:kid/_reset-secret")(withWorkspace(ws => resetApikeySecret(ws, call.param("kid")).map(ok))),
    route("DELETE", "/workspaces/:id/apikeys/:kid") {
      withWorkspace { ws =>
        writable(ws)
        workspaceApikey(ws, call.param("kid")).flatMap(k => Apikeys.delete(Apikeys.idOf(k))).map(_ => Results.NoContent)
      }
    },

    // webhooks
    route("GET", "/workspaces/:id/webhooks")(withWorkspace(ws => Webhooks.list(ws.id).map(ws => ok(JsArray(ws.map(webhookJson)))))),
    route("POST", "/workspaces/:id/webhooks", wantsBody = true)(withWorkspace(ws => saveWebhook(ws, call.form, None).map(w => Results.Created(w)))),
    route("GET", "/workspaces/:id/webhooks/:wid")(withWorkspace(ws => workspaceWebhook(ws, call.param("wid")).map(w => ok(webhookJson(w))))),
    route("PUT", "/workspaces/:id/webhooks/:wid", wantsBody = true) {
      withWorkspace(ws => workspaceWebhook(ws, call.param("wid")).flatMap(w => saveWebhook(ws, call.form, Some(w))).map(ok))
    },
    route("DELETE", "/workspaces/:id/webhooks/:wid") {
      withWorkspace { ws =>
        writable(ws)
        workspaceWebhook(ws, call.param("wid")).flatMap(w => Webhooks.delete(Webhooks.idOf(w))).map(_ => Results.NoContent)
      }
    },
    route("GET", "/workspaces/:id/webhooks/:wid/_status") {
      withWorkspace { ws =>
        workspaceWebhook(ws, call.param("wid")).flatMap(w => ext.webhooks.statusJson(Webhooks.idOf(w))).map {
          case Some(status) => ok(status)
          case None         => ok(Json.obj("delivering" -> false, "reason" -> "this node does not deliver it (disabled, or another node does)"))
        }
      }
    },

    // activity
    route("POST", "/workspaces/:id/analytics/_query", wantsBody = true)(withWorkspace(ws => runQuery(ws, call.form))),
    route("GET", "/workspaces/:id/live")(withWorkspace(ws => live(ws).map(ok))),
    route("GET", "/workspaces/:id/asyncapi")(withWorkspace(ws => ok(asyncapi(ws)).vfuture))
  )
}
