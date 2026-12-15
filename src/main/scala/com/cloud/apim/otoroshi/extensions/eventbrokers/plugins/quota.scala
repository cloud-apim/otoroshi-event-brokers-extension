package otoroshi_plugins.com.cloud.apim.otoroshi.extensions.eventbrokers.plugins

import com.cloud.apim.otoroshi.extensions.eventbrokers.plugins.MessageQuota
import otoroshi.env.Env
import otoroshi.next.plugins.api.*
import otoroshi.utils.syntax.implicits.*
import otoroshi_plugins.com.cloud.apim.otoroshi.extensions.eventbrokers.EventBrokersExtension
import play.api.libs.json.*

import scala.concurrent.{ExecutionContext, Future}

/** the quotas of the events published and consumed by a consumer, counted by the plugins of the route (MessageQuota) */
class EventBrokersQuota extends NgAccessValidator {

  override def name: String                      = "Cloud APIM - Events quotas"
  override def description: Option[String]       =
    "The quotas of the events a consumer publishes and consumes through the plugins of the route: a minute, a day, a month. A call is one publication of a batch, or one stream however long it lasts: these quotas count the events.".some
  override def core: Boolean                     = false
  override def visibility: NgPluginVisibility    = NgPluginVisibility.NgUserLand
  override def categories: Seq[NgPluginCategory] = Seq(NgPluginCategory.Custom("Cloud APIM"), NgPluginCategory.Custom("Event Brokers"), NgPluginCategory.AccessControl)
  override def steps: Seq[NgStep]                = Seq(NgStep.ValidateAccess)
  override def defaultConfigObject: Option[NgPluginConfig] = Some(MessageQuota.Config.default)
  override def noJsForm: Boolean                 = true
  override def configFlow: Seq[String]           = MessageQuota.Config.configFlow
  override def configSchema: Option[JsObject]    = MessageQuota.Config.configSchema

  override def start(env: Env): Future[Unit] = {
    env.adminExtensions.extension[EventBrokersExtension].foreach { ext =>
      ext.logger.info("the 'Events quotas' plugin is available !")
    }
    ().vfuture
  }

  override def access(ctx: NgAccessContext)(using env: Env, ec: ExecutionContext): Future[NgAccess] = {
    val config = ctx.cachedConfig(internalName)(MessageQuota.Config.format).getOrElse(MessageQuota.Config.default)
    MessageQuota.scopeOf(config, ctx.attrs).foreach(scope => ctx.attrs.put(MessageQuota.ScopeKey -> scope))
    NgAccess.NgAllowed.vfuture
  }
}
