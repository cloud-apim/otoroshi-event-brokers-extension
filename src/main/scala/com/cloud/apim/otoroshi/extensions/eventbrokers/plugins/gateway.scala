package otoroshi_plugins.com.cloud.apim.otoroshi.extensions.eventbrokers.plugins

import com.cloud.apim.otoroshi.extensions.eventbrokers.plugins.*
import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.Flow
import otoroshi.env.Env
import otoroshi.models.ApiKey
import otoroshi.next.plugins.api.*
import otoroshi.next.proxy.NgProxyEngineError
import otoroshi.utils.TypedMap
import otoroshi.utils.http.RequestImplicits.*
import otoroshi.utils.syntax.implicits.*
import otoroshi_plugins.com.cloud.apim.otoroshi.extensions.eventbrokers.EventBrokersExtension
import play.api.http.websocket.Message
import play.api.libs.json.*
import play.api.mvc.{Result, Results}

import scala.concurrent.{ExecutionContext, Future}

/**
 * Serves the channels of a route, each bound to a connection (see `EventsGatewayConfig`):
 *
 *  - `GET /channels`: the channels the caller may use
 *  - `POST /channels/<name>/events`: publish (what the http ingester reads)
 *  - `GET /channels/<name>/events`: consume, as ndjson, or as server-sent events with `Accept: text/event-stream`
 *  - `/channels/<name>/ws`: a websocket publishing what the client sends and sending what the channel
 *    delivers (`mode=publish` or `mode=subscribe` for one side only)
 *  - `POST /channels/<name>/request`: request reply
 *  - `GET /asyncapi.json`: the AsyncAPI document of the channels the caller may use
 *
 * Every call is served the way the plugin bound to a single connection serves it (see `Serving`), under the
 * options and the policy of its channel. An api key may be narrowed to some channels and operations by its
 * `event_brokers_scopes` metadata (see `Scopes`).
 */
class EventsGateway extends NgBackendCall with NgWebsocketBackendPlugin {

  override def name: String                      = "Cloud APIM - Events gateway"
  override def description: Option[String]       =
    "Serves channels bound to event broker connections: publish, consume (ndjson, server-sent events, websockets), request reply, and their AsyncAPI document".some
  override def core: Boolean                     = false
  override def visibility: NgPluginVisibility    = NgPluginVisibility.NgUserLand
  override def categories: Seq[NgPluginCategory] = Seq(NgPluginCategory.Custom("Cloud APIM"), NgPluginCategory.Custom("Event Brokers"))

  override def steps: Seq[NgStep]                          = Seq(NgStep.CallBackend)
  override def defaultConfigObject: Option[NgPluginConfig] = Some(EventsGatewayConfig.default)
  override def noJsForm: Boolean                           = true
  override def configFlow: Seq[String]                     = EventsGatewayConfig.configFlow
  override def configSchema: Option[JsObject]              = EventsGatewayConfig.configSchema

  override def useDelegates: Boolean = false

  override def start(env: Env): Future[Unit] = {
    env.adminExtensions.extension[EventBrokersExtension].foreach { ext =>
      ext.logger.info("the 'Events gateway' plugin is available !")
    }
    ().vfuture
  }

  private def failure(status: Int, code: String, message: String, headers: (String, String)*): NgProxyEngineError =
    NgProxyEngineError.NgResultProxyEngineError(
      Results.Status(status)(Json.obj("error" -> code, "error_description" -> message)).withHeaders(headers*)
    )

  private def ok(result: Result): Either[NgProxyEngineError, BackendCallResponse] =
    Right(BackendCallResponse(NgPluginHttpResponse.fromResult(result), None))

  private def scopesOf(attrs: TypedMap, apikey: Option[ApiKey] = None): Option[Seq[Scopes.Scope]] =
    Scopes.of(attrs.get(otoroshi.plugins.Keys.ApiKeyKey).orElse(apikey))

  private val notFound = failure(
    404,
    "not_found",
    "the gateway serves /channels, /channels/<name>/events, /channels/<name>/ws, /channels/<name>/request and /asyncapi.json"
  )

  /** a channel the caller may do something on: the others do not exist for it */
  private def visible(config: EventsGatewayConfig, scopes: Option[Seq[Scopes.Scope]], name: String): Either[NgProxyEngineError, GatewayChannel] =
    config.channel(name).filter(c => Scopes.operations(scopes, c).nonEmpty).toRight(failure(404, "channel_not_found", s"no channel '$name'"))

  /** what an operation needs: the channel offers it, the key may do it */
  private def allowed(channel: GatewayChannel, scopes: Option[Seq[Scopes.Scope]], operation: ChannelOperation, allow: => String): Option[NgProxyEngineError] =
    if (!channel.offers(operation)) Some(failure(405, "operation_not_allowed", s"the channel '${channel.name}' does not offer ${operation.name}", "Allow" -> allow))
    else if (!Scopes.allows(scopes, channel.name, operation)) Some(failure(403, "forbidden", s"the api key cannot ${operation.name} on '${channel.name}'"))
    else None

  /** the methods a channel answers on its events endpoint */
  private def eventsMethods(channel: GatewayChannel): String =
    (Option.when(channel.offers(ChannelOperation.Subscribe))("GET") ++ Option.when(channel.offers(ChannelOperation.Publish))("POST")).mkString(", ")

  // what the gateway refuses goes out as a response, so the call has its gateway event (see `PluginUtils.answered`)
  override def callBackend(ctx: NgbBackendCallContext, delegates: () => Future[Either[NgProxyEngineError, BackendCallResponse]])(using
      env: Env,
      ec: ExecutionContext,
      mat: Materializer
  ): Future[Either[NgProxyEngineError, BackendCallResponse]] = PluginUtils.answering(ctx.attrs)(serve(ctx))

  private def serve(ctx: NgbBackendCallContext)(using
      env: Env,
      ec: ExecutionContext,
      mat: Materializer
  ): Future[Either[NgProxyEngineError, BackendCallResponse]] = {
    val config = ctx.cachedConfig(internalName)(EventsGatewayConfig.format).getOrElse(EventsGatewayConfig.default)
    val scopes = scopesOf(ctx.attrs, ctx.apikey)
    val method = ctx.request.method.toUpperCase
    def serve(name: String)(f: GatewayChannel => Future[Either[NgProxyEngineError, BackendCallResponse]]): Future[Either[NgProxyEngineError, BackendCallResponse]] =
      visible(config, scopes, name) match {
        case Left(error)    => error.leftf
        case Right(channel) => f(channel)
      }
    def guarded(channel: GatewayChannel, operation: ChannelOperation, allow: => String)(f: => Future[Either[NgProxyEngineError, BackendCallResponse]]) =
      allowed(channel, scopes, operation, allow) match {
        case Some(error) => error.leftf
        case None        => f
      }
    GatewayEndpoint.of(ctx.request.path) match {
      case GatewayEndpoint.Channels if method == "GET"       =>
        val channels = config.channels.filter(_.enabled).map(c => (c, Scopes.operations(scopes, c))).filter(_._2.nonEmpty).map { (c, ops) =>
          Json.obj("name" -> c.name, "description" -> c.description, "operations" -> ops.map(_.name))
        }
        ok(Results.Ok(Json.obj("channels" -> channels))).vfuture
      case GatewayEndpoint.AsyncApi if method == "GET"       =>
        val channels = config.channels.filter(_.enabled).map(c => (c, Scopes.operations(scopes, c)))
        val prefix   = GatewayEndpoint.prefixOf(ctx.rawRequest.thePath)
        ok(Results.Ok(GatewayAsyncApi.document(ctx.route, ctx.rawRequest.theHost, ctx.rawRequest.theSecured, prefix, channels))).vfuture
      case GatewayEndpoint.Channels | GatewayEndpoint.AsyncApi =>
        failure(405, "method_not_allowed", s"$method is not served here", "Allow" -> "GET").leftf
      case GatewayEndpoint.Events(name)                       =>
        serve(name) { channel =>
          method match {
            case "POST" =>
              guarded(channel, ChannelOperation.Publish, eventsMethods(channel))(Serving.publish(channel.binding, ctx.request, ctx.route, ctx.attrs, Some(channel.name)))
            case "GET"  =>
              guarded(channel, ChannelOperation.Subscribe, eventsMethods(channel)) {
                val sse = ctx.request.headers.exists((k, v) => k.equalsIgnoreCase("accept") && v.toLowerCase.contains("text/event-stream"))
                if (sse) Serving.stream(channel.binding, ctx.request, ctx.route, ctx.attrs, Some(channel.name))
                else Serving.consume(channel.binding, ctx.request, ctx.route, ctx.attrs, Some(channel.name))
              }
            case _      => failure(405, "method_not_allowed", s"$method is not served here", "Allow" -> eventsMethods(channel)).leftf
          }
        }
      case GatewayEndpoint.Request(name)                      =>
        serve(name) { channel =>
          if (method != "POST") failure(405, "method_not_allowed", s"$method is not served here", "Allow" -> "POST").leftf
          else guarded(channel, ChannelOperation.Request, "")(Serving.requestReply(channel.binding, ctx.request, ctx.route, ctx.attrs, Some(channel.name)))
        }
      case GatewayEndpoint.Websocket(name)                    =>
        serve(name)(_ => failure(426, "upgrade_required", "a websocket is opened here", "Upgrade" -> "websocket", "Connection" -> "Upgrade").leftf)
      case GatewayEndpoint.Unknown                            => notFound.leftf
    }
  }

  override def callBackendOrError(ctx: NgWebsocketPluginContext)(using env: Env, ec: ExecutionContext): Future[Either[NgProxyEngineError, Flow[Message, Message, ?]]] = {
    val config = ctx.cachedConfig(internalName)(EventsGatewayConfig.format).getOrElse(EventsGatewayConfig.default)
    val scopes = scopesOf(ctx.attrs)
    GatewayEndpoint.of(ctx.request.path) match {
      case GatewayEndpoint.Websocket(name) =>
        visible(config, scopes, name) match {
          case Left(error)    => error.leftf
          case Right(channel) =>
            val sides  = Seq(ChannelOperation.Publish, ChannelOperation.Subscribe)
            // what the client asks for (both sides it may use, by default)
            val wanted = ctx.request.getQueryString("mode").map(_.trim.toLowerCase) match {
              case None | Some("") | Some("both") => Right(sides.filter(op => channel.offers(op) && Scopes.allows(scopes, channel.name, op)))
              case Some(mode)                     =>
                sides.find(_.name == mode).map(Seq(_)).toRight(failure(400, "bad_request", s"mode is publish, subscribe or both, not '$mode'"))
            }
            wanted.flatMap { ops =>
              if (ops.isEmpty) Left(failure(405, "operation_not_allowed", s"the channel '${channel.name}' offers neither publish nor subscribe"))
              else ops.flatMap(op => allowed(channel, scopes, op, "")).headOption.toLeft(ops)
            } match {
              case Left(error) => error.leftf
              case Right(ops)  =>
                Serving.websocket(
                  in = Option.when(ops.contains(ChannelOperation.Publish))(channel.binding),
                  out = Option.when(ops.contains(ChannelOperation.Subscribe))(channel.binding),
                  ctx.request,
                  ctx.route,
                  ctx.attrs,
                  Some(channel.name)
                )
            }
        }
      case _                               => failure(404, "not_found", "websockets are opened on /channels/<name>/ws").leftf
    }
  }
}
