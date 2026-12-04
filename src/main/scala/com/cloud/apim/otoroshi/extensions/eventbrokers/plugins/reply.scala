package otoroshi_plugins.com.cloud.apim.otoroshi.extensions.eventbrokers.plugins

import com.cloud.apim.otoroshi.extensions.eventbrokers.plugins.{EventBrokerPluginConfig, PluginUtils, Serving}
import org.apache.pekko.stream.Materializer
import otoroshi.env.Env
import otoroshi.next.plugins.api.*
import otoroshi.next.proxy.NgProxyEngineError
import otoroshi.utils.syntax.implicits.*
import play.api.libs.json.*

import scala.concurrent.{ExecutionContext, Future}

/** Request-reply over a broker, see `Serving.requestReply` */
class HttpEventsRequestReply extends NgBackendCall {

  override def name: String                      = "Cloud APIM - Events request reply"
  override def description: Option[String]       = "Publishes the request as an event, and answers with the event that replies to it".some
  override def core: Boolean                     = false
  override def visibility: NgPluginVisibility    = NgPluginVisibility.NgUserLand
  override def categories: Seq[NgPluginCategory] = Seq(NgPluginCategory.Custom("Cloud APIM"), NgPluginCategory.Custom("Event Brokers"))

  override def steps: Seq[NgStep]                          = Seq(NgStep.CallBackend)
  override def defaultConfigObject: Option[NgPluginConfig] = Some(EventBrokerPluginConfig.default)
  override def noJsForm: Boolean                           = true
  override def configFlow: Seq[String]                     = EventBrokerPluginConfig.configFlow
  override def configSchema: Option[JsObject]              = EventBrokerPluginConfig.configSchema

  override def useDelegates: Boolean = false

  override def callBackend(ctx: NgbBackendCallContext, delegates: () => Future[Either[NgProxyEngineError, BackendCallResponse]])(using
      env: Env,
      ec: ExecutionContext,
      mat: Materializer
  ): Future[Either[NgProxyEngineError, BackendCallResponse]] = {
    val config = ctx.cachedConfig(internalName)(EventBrokerPluginConfig.format).getOrElse(EventBrokerPluginConfig.default)
    PluginUtils.answering(ctx.attrs)(Serving.requestReply(config, ctx.request, ctx.route, ctx.attrs))
  }
}
