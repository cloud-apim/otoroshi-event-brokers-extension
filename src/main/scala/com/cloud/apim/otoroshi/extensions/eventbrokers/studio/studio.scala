package com.cloud.apim.otoroshi.extensions.eventbrokers.studio

import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.{Source, StreamConverters}
import org.apache.pekko.util.ByteString
import otoroshi.env.Env
import otoroshi.models.{BackOfficeUser, EntityLocation, PrivateAppsUser}
import otoroshi.next.extensions.*
import otoroshi.next.models.{NgRoute, NgTarget}
import otoroshi.next.plugins.api.{NgBackendCall, NgPluginHttpRequest, NgbBackendCallContext}
import otoroshi.next.proxy.NgProxyEngineError
import otoroshi.utils.cache.types.UnboundedTrieMap
import otoroshi.utils.syntax.implicits.*
import play.api.http.HttpEntity
import play.api.libs.json.*
import play.api.mvc.{RequestHeader, Result, Results}

import scala.concurrent.duration.DurationInt
import scala.concurrent.{ExecutionContext, Future}

/**
 * The settings of Events Studio, edited in the danger zone of Otoroshi and stored in
 * `globalConfig.extensions.cloud-apim_extensions_eventbrokers.eventsstudio`.
 */
final case class EventsStudioConfig(raw: JsObject) {
  def enabled: Boolean            = raw.select("enabled").asOptBoolean.getOrElse(true)
  def domain(env: Env): String    = raw.select("domain").asOptString.map(_.trim).filter(_.nonEmpty).getOrElse(env.domain)
  /** `subdomain`: `<slug>.<domain>`, `path`: `<domain>/<slug>` */
  def exposure: String            = raw.select("exposure").asOptString.filter(v => v == "subdomain" || v == "path").getOrElse("subdomain")
  def publicScheme(env: Env): String = raw.select("public_scheme").asOptString.filter(_.nonEmpty).getOrElse(env.exposedRootScheme)
  def publicPort(env: Env): String   = raw.select("public_port").asOpt[JsValue] match {
    case Some(JsNumber(v)) if v.toInt == 80 || v.toInt == 443 => ""
    case Some(JsNumber(v))                                    => s":${v.toInt}"
    case Some(JsString(v)) if v.trim.nonEmpty                 => if (v.trim.startsWith(":")) v.trim else s":${v.trim}"
    case _                                                    => env.bestExposedPort
  }
  def quota(name: String): Long = raw.select(name).asOpt[Long].getOrElse(10000000L)

  def frontendJson(env: Env): JsObject = Json.obj(
    "enabled"                  -> enabled,
    "domain"                   -> domain(env),
    "exposure"                 -> exposure,
    "public_scheme"            -> publicScheme(env),
    "public_port"              -> publicPort(env),
    "default_throttling_quota" -> quota("default_throttling_quota"),
    "default_daily_quota"      -> quota("default_daily_quota"),
    "default_monthly_quota"    -> quota("default_monthly_quota")
  )
}

object EventsStudioConfig {
  val configKey: String = "cloud-apim.extensions.EventBrokers".replace(".", "_")
  def current(env: Env): EventsStudioConfig = {
    val gc = env.datastores.globalConfigDataStore.latest()(using env.otoroshiExecutionContext, env)
    EventsStudioConfig(gc.extensions.get(configKey).flatMap(_.select("eventsstudio").asOpt[JsObject]).getOrElse(Json.obj()))
  }
}

/** what the front of the studio and its api agree on */
object EventsStudioNames {
  val BasePath     = "/extensions/cloud-apim/events-studio"
  val AssetsPath   = "/extensions/assets/cloud-apim/extensions/event-brokers/studio"
  // the backoffice routes (session of the backoffice)
  val BackofficeApiPath = "/extensions/cloud-apim/extensions/event-brokers/studio"
  // the admin api of the studio
  val AdminApiPath = "/api/extensions/cloud-apim/extensions/event-brokers/studio"
  val GatewayPlugin = "cp:otoroshi_plugins.com.cloud.apim.otoroshi.extensions.eventbrokers.plugins.EventsGateway"

  val MetaFlag      = "events_studio"
  val MetaWorkspace = "events_studio_workspace"
  val MetaKind      = "events_studio_kind"

  def teamIdOf(wsId: String): String     = s"team_events_studio_$wsId"
  def routeIdOf(wsId: String): String    = s"route_events_studio_$wsId"
  def consumerTagOf(wsId: String): String = s"events_studio_ws_$wsId"
}

/**
 * The page of Events Studio, its assets, and the console: the calls of the studio to the channels of a
 * workspace, served by the events gateway of its route in process for the backoffice user (no api key, no http
 * hop: the scopes of the keys do not apply, the options and the policy of the channels do).
 */
class EventsStudio(env: Env) {

  import EventsStudioNames.*

  private given ec: ExecutionContext = env.otoroshiExecutionContext
  private given mat: Materializer    = env.otoroshiMaterializer
  private given ev: Env              = env

  private val resourcesRoot = "cloudapim/extensions/event-brokers/studio"
  private val assetsCache   = new UnboundedTrieMap[String, Option[ByteString]]()

  private def readResource(path: String): Option[ByteString] = {
    def read() = env.environment.resourceAsStream(path).map { stream =>
      StreamConverters.fromInputStream(() => stream).runFold(ByteString.empty)(_ ++ _).awaitf(10.seconds)
    }
    if (env.isDev) read() else assetsCache.getOrElseUpdate(path, read())
  }

  private def unauthorized: Future[Result] =
    Results.Unauthorized(Json.obj("error" -> "unauthorized", "error_description" -> "you're not logged in")).vfuture

  /** the scripts and the styles of the build (ui/events-studio), from its vite manifest */
  def entryAssets(name: String = "src/main.jsx"): (Seq[String], Seq[String]) =
    readResource(s"$resourcesRoot/manifest.json").map(_.utf8String.parseJson) match {
      case None           => (Seq.empty, Seq.empty)
      case Some(manifest) =>
        val entry = manifest.select(name).asOpt[JsObject].getOrElse(Json.obj())
        val js    = entry.select("file").asOptString.toSeq.map(f => s"$AssetsPath/$f")
        def stylesOf(key: String, seen: Set[String]): Seq[String] = {
          val chunk    = manifest.select(key).asOpt[JsObject].getOrElse(Json.obj())
          val imported = chunk.select("imports").asOpt[Seq[String]].getOrElse(Seq.empty).filterNot(seen.contains)
          imported.flatMap(i => stylesOf(i, seen ++ imported + i)) ++ chunk.select("css").asOpt[Seq[String]].getOrElse(Seq.empty)
        }
        (js, stylesOf(name, Set(name)).distinct.map(f => s"$AssetsPath/$f"))
    }

  val themePreference = "events_studio_theme"

  def themeOf(u: BackOfficeUser): Future[String] =
    env.datastores.adminPreferencesDatastore
      .getPreference(u.email, themePreference)
      .map(_.flatMap(_.asOpt[String]).filter(t => t == "light" || t == "dark" || t == "system").getOrElse("system"))
      .recover { case _ => "system" }

  private def bootstrapJson(u: BackOfficeUser, config: EventsStudioConfig, theme: String): JsObject = Json.obj(
    "theme"       -> theme,
    "basePath"    -> BasePath,
    "adminUrl"    -> "/bo/dashboard",
    "apiPath"     -> BackofficeApiPath,
    "extensionId" -> "cloud-apim.extensions.EventBrokers",
    "user"        -> Json.obj("email" -> u.email, "name" -> u.name, "superAdmin" -> u.rights.superAdmin, "rights" -> u.rights.json),
    "config"      -> config.frontendJson(env),
    "otoroshi"    -> Json.obj("version" -> env.otoroshiVersion, "domain" -> env.domain)
  )

  // for the vite dev server (see ui/events-studio/README.md), that cannot get the values injected in the page
  def handleBootstrap(user: Option[BackOfficeUser]): Future[Result] = user match {
    case None    => unauthorized
    case Some(u) => themeOf(u).map(theme => Results.Ok(bootstrapJson(u, EventsStudioConfig.current(env), theme)))
  }

  def handlePage(req: RequestHeader, user: Option[BackOfficeUser]): Future[Result] = user match {
    case None    =>
      Results.Redirect("/bo/dashboard").addingToSession("bo-redirect-after-login" -> s"${env.rootScheme}${req.host}${req.uri}")(using req).vfuture
    case Some(u) =>
      val config = EventsStudioConfig.current(env)
      if (!config.enabled) Results.NotFound(Json.obj("error" -> "not_found", "error_description" -> "Events Studio is disabled")).vfuture
      else
        themeOf(u).map { theme =>
          val bootstrap         = bootstrapJson(u, config, theme).stringify.replace("<", "\\u003c")
          val (scripts, styles) = entryAssets()
          val missing           =
            if (scripts.isEmpty) """<p style="font-family:sans-serif;padding:2rem">The front of Events Studio is not in this build: <code>npm run build</code> in <code>ui/events-studio</code>.</p>"""
            else ""
          val html              =
            s"""<!doctype html>
               |<html lang="en">
               |<head>
               |  <meta charset="utf-8" />
               |  <meta name="viewport" content="width=device-width, initial-scale=1" />
               |  <title>Events Studio - Otoroshi</title>
               |  <link rel="icon" type="image/png" href="/__otoroshi_assets/images/otoroshi-logo-color.png" />
               |  <script>window.__EVENTS_STUDIO__ = $bootstrap;(function(){try{var t=window.__EVENTS_STUDIO__.theme;if(t!=='dark'&&t!=='light'){t=window.matchMedia&&window.matchMedia('(prefers-color-scheme: dark)').matches?'dark':'light'}document.documentElement.setAttribute('data-theme',t)}catch(e){}})();</script>
               |  ${styles.map(s => s"""<link rel="stylesheet" href="$s" />""").mkString("\n  ")}
               |  ${scripts.map(s => s"""<script type="module" src="$s"></script>""").mkString("\n  ")}
               |</head>
               |<body>
               |  <div id="root">$missing</div>
               |</body>
               |</html>""".stripMargin
          Results.Ok(html).as("text/html; charset=utf-8").withHeaders("Cache-Control" -> "no-cache, no-store")
        }
  }

  private def contentTypeOf(path: String): String = path.split("\\.").lastOption.map(_.toLowerCase) match {
    case Some("js")    => "application/javascript"
    case Some("css")   => "text/css"
    case Some("json")  => "application/json"
    case Some("svg")   => "image/svg+xml"
    case Some("png")   => "image/png"
    case Some("woff2") => "font/woff2"
    case Some("woff")  => "font/woff"
    case _             => "application/octet-stream"
  }

  def handleAsset(req: RequestHeader): Future[Result] = {
    val path = req.path.stripPrefix(AssetsPath).stripPrefix("/")
    if (path.isEmpty || path.contains("..") || path == "manifest.json") Results.NotFound("not found").vfuture
    else
      readResource(s"$resourcesRoot/$path") match {
        case None        => Results.NotFound("not found").vfuture
        case Some(bytes) =>
          val immutable = path.startsWith("assets/")
          Results
            .Ok(bytes)
            .as(contentTypeOf(path))
            .withHeaders("Cache-Control" -> (if (immutable && !env.isDev) "public, max-age=31536000, immutable" else "no-cache"))
            .vfuture
      }
  }

  // ---------------------------------------------------------------------------------------------
  // the console
  // ---------------------------------------------------------------------------------------------

  private def withWorkspaceRoute(wsId: String, user: BackOfficeUser, write: Boolean)(f: NgRoute => Future[Result]): Future[Result] =
    env.datastores.routeDataStore.findById(routeIdOf(wsId)).flatMap {
      case Some(route) if route.metadata.get(MetaWorkspace).contains(wsId) =>
        val canRead  = user.rights.canReadTeams(route.location.tenant, route.location.teams)
        val canWrite = user.rights.canWriteTeams(route.location.tenant, route.location.teams)
        if (!canRead) Results.NotFound(Json.obj("error" -> "not_found", "error_description" -> "workspace not found")).vfuture
        else if (write && !canWrite) Results.Forbidden(Json.obj("error" -> "forbidden", "error_description" -> "you cannot write this workspace")).vfuture
        else f(route)
      case _                                                               =>
        Results.NotFound(Json.obj("error" -> "not_found", "error_description" -> "workspace not found")).vfuture
    }

  /** what the console does: reading a channel needs to read the workspace, publishing or requesting to write it */
  def handleConsole(ctx: AdminExtensionRouterContext[AdminExtensionBackofficeAuthRoute], req: RequestHeader, user: Option[BackOfficeUser], body: Option[Source[ByteString, ?]]): Future[Result] =
    user match {
      case None    => unauthorized
      case Some(u) =>
        val wsId = ctx.named("id").getOrElse("--")
        withWorkspaceRoute(wsId, u, write = req.method != "GET")(route => callGateway(route, wsId, req, studioUser(u.email, u.name), body))
    }

  /**
   * A call of the events gateway of the workspace route, in process, for a studio user: the engine is bypassed,
   * the plugin serves the call as it serves a caller without api key. `<proxy>/channels/orders/events` is
   * `/channels/orders/events` on the route.
   */
  def callGateway(route: NgRoute, wsId: String, req: RequestHeader, requestUser: PrivateAppsUser, body: Option[Source[ByteString, ?]]): Future[Result] = {
    val slot = route.plugins.slots.find(s => s.plugin == GatewayPlugin && s.enabled)
    (slot, env.scriptManager.getAnyScript[NgBackendCall](GatewayPlugin)) match {
      case _ if !route.enabled           => Results.Forbidden(Json.obj("error" -> "forbidden", "error_description" -> "this workspace is disabled")).vfuture
      case (None, _)                     => Results.NotFound(Json.obj("error" -> "not_found", "error_description" -> "the workspace route has no enabled events gateway")).vfuture
      case (_, Left(err))                => Results.InternalServerError(Json.obj("error" -> "internal_error", "error_description" -> s"the events gateway is not available: $err")).vfuture
      case (Some(instance), Right(plugin)) =>
        body.map(_.runFold(ByteString.empty)(_ ++ _)).getOrElse(ByteString.empty.vfuture).flatMap { bytes =>
          val domain    = route.frontend.domains.head
          val path      = req.path.split(s"/workspaces/$wsId/proxy", 2).lastOption.filter(_.nonEmpty).getOrElse("/")
          val query     = if (req.rawQueryString.isEmpty) "" else s"?${req.rawQueryString}"
          val snowflake = env.snowflakeGenerator.nextIdStr()
          val passed    = Seq("Accept", "Content-Type", "Last-Event-ID").flatMap(h => req.headers.get(h).map(h -> _)) ++
            req.headers.headers.filter((k, _) => k.toLowerCase.startsWith("ce-") || k.toLowerCase.startsWith("x-ca-event-broker-opts-"))
          val headers   = Map("Host" -> domain.domain) ++ passed ++ (if (bytes.nonEmpty) Map("Content-Length" -> bytes.size.toString) else Map.empty)
          val request   = NgPluginHttpRequest(
            url = s"${EventsStudioConfig.current(env).publicScheme(env)}://${domain.domain}${domain.path.stripSuffix("/")}$path$query",
            method = req.method,
            headers = headers,
            cookies = Seq.empty,
            version = req.version,
            clientCertificateChain = () => None,
            body = if (bytes.isEmpty) Source.empty else Source.single(bytes),
            backend = None
          )
          val attrs     = otoroshi.utils.TypedMap.empty.put(
            otoroshi.plugins.Keys.RequestKey          -> req,
            otoroshi.plugins.Keys.SnowFlakeKey        -> snowflake,
            otoroshi.plugins.Keys.RequestTimestampKey -> org.joda.time.DateTime.now(),
            otoroshi.plugins.Keys.RequestStartKey     -> System.currentTimeMillis(),
            otoroshi.plugins.Keys.ElCtxKey            -> Map("requestId" -> snowflake, "requestSnowflake" -> snowflake),
            otoroshi.plugins.Keys.UserKey             -> requestUser,
            otoroshi.next.plugins.Keys.RouteKey       -> route
          )
          val callCtx   = NgbBackendCallContext(
            snowflake = snowflake,
            rawRequest = req,
            request = request,
            route = route,
            backend = route.backend.targets.headOption.getOrElse(NgTarget.default),
            user = Some(requestUser),
            apikey = None,
            config = instance.config.raw,
            globalConfig = env.datastores.globalConfigDataStore.latest().plugins.config,
            attrs = attrs,
            idx = route.plugins.slots.indexOf(instance)
          )
          val noDelegates = () => Left(NgProxyEngineError.NgResultProxyEngineError(Results.NotFound(Json.obj("error" -> "not_found")))).vfuture
          plugin
            .callBackend(callCtx, noDelegates)
            .flatMap {
              case Left(err)   => err.asResult()
              case Right(resp) =>
                val r       = resp.response
                val skipped = Set("content-type", "content-length", "transfer-encoding")
                Results
                  .Status(r.status)
                  .sendEntity(HttpEntity.Streamed(r.body, r.header("Content-Length").flatMap(_.toLongOption), r.header("Content-Type")))
                  .withHeaders(r.headers.toSeq.filterNot((k, _) => skipped.contains(k.toLowerCase))*)
                  .vfuture
            }
            .recover { case e: Throwable => Results.InternalServerError(Json.obj("error" -> "internal_error", "error_description" -> e.getMessage)) }
        }
    }
  }

  /** the studio user, as the request user the plugin sees */
  def studioUser(email: String, name: String): PrivateAppsUser = PrivateAppsUser(
    randomId = s"events-studio-${email.sha256.take(16)}",
    name = name,
    email = email,
    profile = Json.obj("email" -> email, "name" -> name),
    realm = "events-studio",
    authConfigId = "events-studio",
    otoroshiData = None,
    tags = Seq("events-studio"),
    metadata = Map("events_studio_user" -> "true"),
    location = EntityLocation.default
  )

  def backofficeRoutes: Seq[AdminExtensionBackofficeAuthRoute] = Seq(
    AdminExtensionBackofficeAuthRoute("GET", BasePath, wantsBody = false, handle = (_, req, user, _) => handlePage(req, user)),
    AdminExtensionBackofficeAuthRoute("GET", s"$BasePath/*", wantsBody = false, handle = (_, req, user, _) => handlePage(req, user)),
    AdminExtensionBackofficeAuthRoute("GET", s"$BackofficeApiPath/bootstrap", wantsBody = false, handle = (_, _, user, _) => handleBootstrap(user)),
    AdminExtensionBackofficeAuthRoute("GET", s"$BackofficeApiPath/workspaces/:id/proxy/*", wantsBody = false, handle = handleConsole),
    AdminExtensionBackofficeAuthRoute("POST", s"$BackofficeApiPath/workspaces/:id/proxy/*", wantsBody = true, handle = handleConsole)
  )

  def assetRoutes: Seq[AdminExtensionAssetRoute] = Seq(AdminExtensionAssetRoute(s"$AssetsPath/*", handle = (_, req) => handleAsset(req)))
}
