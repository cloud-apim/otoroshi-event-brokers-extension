package com.cloud.apim.otoroshi.extensions.eventbrokers.plugins

import otoroshi.models.ApiKey
import otoroshi.next.models.NgRoute
import otoroshi.next.plugins.api.NgPluginConfig
import otoroshi.utils.syntax.implicits.*
import play.api.libs.json.*

import java.net.URLDecoder
import java.nio.charset.StandardCharsets
import scala.util.{Failure, Success, Try}

/** what a caller does on a channel */
enum ChannelOperation(val name: String) {
  /** sends events: `POST /channels/<name>/events`, or the frames of a websocket */
  case Publish   extends ChannelOperation("publish")
  /** reads events: `GET /channels/<name>/events` (ndjson or server-sent events), or a websocket */
  case Subscribe extends ChannelOperation("subscribe")
  /** request reply: `POST /channels/<name>/request` */
  case Request   extends ChannelOperation("request")
}

object ChannelOperation {
  def apply(name: String): Option[ChannelOperation] = values.find(_.name == name.trim.toLowerCase)
  val defaults: Seq[ChannelOperation]                = Seq(Publish, Subscribe)
}

/**
 * A channel of the events gateway: a name callers use, bound to a connection with the options the route
 * fixes there and the policy of its callers (what every other plugin of the extension is configured with),
 * and the operations it offers.
 */
final case class GatewayChannel(
    name: String,
    description: String = "",
    enabled: Boolean = true,
    operations: Seq[ChannelOperation] = ChannelOperation.defaults,
    binding: EventBrokerPluginConfig = EventBrokerPluginConfig.default
) {
  def offers(operation: ChannelOperation): Boolean = enabled && operations.contains(operation)
  def json: JsObject                               = binding.json.as[JsObject] ++ Json.obj(
    "name"        -> name,
    "description" -> description,
    "enabled"     -> enabled,
    "operations"  -> operations.map(_.name)
  )
}

object GatewayChannel {

  /** what a channel name may be: it is a segment of the paths of the gateway */
  val NamePattern = "^[A-Za-z0-9][A-Za-z0-9._~-]{0,127}$".r

  def validName(name: String): Boolean = NamePattern.matches(name)

  /** lenient: a channel with a wrong field keeps the others, it is fixed in the form */
  def read(json: JsValue): GatewayChannel = GatewayChannel(
    name = json.select("name").asOpt[String].map(_.trim).getOrElse(""),
    description = json.select("description").asOpt[String].getOrElse(""),
    enabled = json.select("enabled").asOpt[Boolean].getOrElse(true),
    operations = json.select("operations").asOpt[Seq[String]].map(_.flatMap(ChannelOperation(_)).distinct).getOrElse(ChannelOperation.defaults),
    binding = EventBrokerPluginConfig.format.reads(json).getOrElse(EventBrokerPluginConfig.default)
  )
}

/** the configuration of the events gateway: its channels */
final case class EventsGatewayConfig(channels: Seq[GatewayChannel] = Seq.empty) extends NgPluginConfig {
  def json: JsValue = EventsGatewayConfig.format.writes(this)

  /** the channel a call names: the first enabled one with that name */
  def channel(name: String): Option[GatewayChannel] = channels.find(c => c.enabled && c.name == name)
}

object EventsGatewayConfig {

  val default = EventsGatewayConfig()

  given format: Format[EventsGatewayConfig] = new Format[EventsGatewayConfig] {
    override def reads(json: JsValue): JsResult[EventsGatewayConfig] =
      Try(EventsGatewayConfig(json.select("channels").asOpt[Seq[JsValue]].getOrElse(Seq.empty).map(GatewayChannel.read))) match {
        case Failure(e) => JsError(e.getMessage)
        case Success(c) => JsSuccess(c)
      }
    override def writes(o: EventsGatewayConfig): JsValue = Json.obj("channels" -> o.channels.map(_.json))
  }

  val configFlow: Seq[String] = Seq("channels")

  val configSchema: Option[JsObject] = {
    val binding = EventBrokerPluginConfig.configSchema.getOrElse(Json.obj())
    Some(
      Json.obj(
        "channels" -> Json.obj(
          "type"   -> "object",
          "array"  -> true,
          "format" -> "form",
          "label"  -> "Channels",
          "help"   -> "Served on /channels/<name>/events (publish with POST, consume with GET), /channels/<name>/ws and /channels/<name>/request",
          "schema" -> (Json.obj(
            "name"        -> Json.obj("type" -> "string", "label" -> "Name", "help" -> "Letters, digits, '.', '_', '~' and '-': it is a segment of the paths"),
            "description" -> Json.obj("type" -> "string", "label" -> "Description"),
            "enabled"     -> Json.obj("type" -> "bool", "label" -> "Enabled"),
            "operations"  -> Json.obj(
              "type"  -> "array",
              "label" -> "Operations",
              "help"  -> "publish, subscribe, request"
            )
          ) ++ binding),
          "flow"   -> (Seq("name", "description", "enabled", "operations") ++ EventBrokerPluginConfig.configFlow)
        )
      )
    )
  }
}

/**
 * What an api key may do on the channels of a route, in its `event_brokers_scopes` metadata: scopes
 * separated by spaces or commas, each `<channel>:<operation>`, where `*` stands for anything
 * (`orders:publish payments:* *:subscribe`) and a channel alone for all its operations. A key without
 * the metadata, or a call without a key, may do everything the channels offer.
 */
object Scopes {

  val MetadataKey = "event_brokers_scopes"

  final case class Scope(channel: String, operation: String) {
    private def glob(pattern: String, value: String): Boolean =
      ("^" + pattern.split("\\*", -1).map(java.util.regex.Pattern.quote).mkString(".*") + "$").r.matches(value)
    def allows(channel: String, operation: ChannelOperation): Boolean =
      glob(this.channel, channel) && (this.operation == "*" || this.operation == operation.name)
  }

  def parse(value: String): Seq[Scope] =
    value.split("[\\s,]+").toSeq.map(_.trim).filter(_.nonEmpty).map { scope =>
      scope.split(":", 2) match {
        case Array(channel, operation) => Scope(channel, operation.toLowerCase)
        case _                         => Scope(scope, "*")
      }
    }

  /** none: everything is allowed */
  def of(apikey: Option[ApiKey]): Option[Seq[Scope]] = apikey.flatMap(_.metadata.get(MetadataKey)).map(parse)

  def allows(scopes: Option[Seq[Scope]], channel: String, operation: ChannelOperation): Boolean =
    scopes.forall(_.exists(_.allows(channel, operation)))

  /** what the caller may do on a channel: what it offers, narrowed by the scopes */
  def operations(scopes: Option[Seq[Scope]], channel: GatewayChannel): Seq[ChannelOperation] =
    if (!channel.enabled) Seq.empty else channel.operations.filter(op => allows(scopes, channel.name, op))
}

/** the endpoints of the gateway, read from the end of the path: the route may serve it under any prefix */
enum GatewayEndpoint {
  case Channels
  case Events(channel: String)
  case Websocket(channel: String)
  case Request(channel: String)
  case AsyncApi
  case Unknown
}

object GatewayEndpoint {

  private val ChannelsPath = "^(.*?)/channels/?$".r
  private val ChannelPath  = "^(.*?)/channels/([^/]+)/(events|ws|request)/?$".r
  private val AsyncApiPath = "^(.*?)/asyncapi\\.json$".r

  private def decode(segment: String): String = Try(URLDecoder.decode(segment, StandardCharsets.UTF_8)).getOrElse(segment)

  def of(path: String): GatewayEndpoint = path match {
    case ChannelsPath(_)                  => Channels
    case ChannelPath(_, name, "events")   => Events(decode(name))
    case ChannelPath(_, name, "ws")       => Websocket(decode(name))
    case ChannelPath(_, name, "request")  => Request(decode(name))
    case AsyncApiPath(_)                  => AsyncApi
    case _                                => Unknown
  }

  /** where the gateway is served, from the path of a call to its AsyncAPI document */
  def prefixOf(path: String): String = path match {
    case AsyncApiPath(prefix) => prefix
    case _                    => ""
  }
}

/** the AsyncAPI 3.0 document of the channels a caller may use */
object GatewayAsyncApi {

  private val message = Json.obj("$ref" -> "#/components/messages/cloudevent")

  private def operation(action: String, channel: String, summary: String): JsObject = Json.obj(
    "action"   -> action,
    "channel"  -> Json.obj("$ref" -> s"#/channels/$channel"),
    "summary"  -> summary,
    "messages" -> Json.arr(Json.obj("$ref" -> s"#/channels/$channel/messages/cloudevent"))
  )

  private def channel(address: String, title: String, description: String, server: String): JsObject = Json.obj(
    "address"  -> address,
    "title"    -> title,
    "servers"  -> Json.arr(Json.obj("$ref" -> s"#/servers/$server")),
    "messages" -> Json.obj("cloudevent" -> message)
  ) ++ (if (description.nonEmpty) Json.obj("description" -> description) else Json.obj())

  def document(route: NgRoute, host: String, secured: Boolean, prefix: String, channels: Seq[(GatewayChannel, Seq[ChannelOperation])]): JsObject = {
    val pathname = Option(prefix).map(_.stripSuffix("/")).filter(_.nonEmpty).map(p => Json.obj("pathname" -> p)).getOrElse(Json.obj())
    val defined  = channels.filter(_._2.nonEmpty)
    val entries  = defined.map { (c, ops) =>
      val name        = c.name
      val publish     = ops.contains(ChannelOperation.Publish)
      val subscribe   = ops.contains(ChannelOperation.Subscribe)
      val http        = Option.when(publish || subscribe)(
        name -> channel(s"/channels/$name/events", name, c.description, "http")
      )
      val ws          = Option.when(publish || subscribe)(
        s"${name}_ws" -> channel(s"/channels/$name/ws", s"$name (websocket)", c.description, "websocket")
      )
      val request     = Option.when(ops.contains(ChannelOperation.Request))(
        s"${name}_request" -> channel(s"/channels/$name/request", s"$name (request reply)", c.description, "http")
      )
      val operations  = Seq(
        Option.when(publish)(s"$name.publish" -> operation("receive", name, s"Publish events to $name: POST, one event or a batch")),
        Option.when(subscribe)(s"$name.subscribe" -> operation("send", name, s"Consume the events of $name: GET, as ndjson or server-sent events")),
        Option.when(publish)(s"$name.websocket.publish" -> operation("receive", s"${name}_ws", s"Publish events to $name over a websocket")),
        Option.when(subscribe)(s"$name.websocket.subscribe" -> operation("send", s"${name}_ws", s"Consume the events of $name over a websocket")),
        Option.when(ops.contains(ChannelOperation.Request))(
          s"$name.request" -> (operation("receive", s"${name}_request", s"Send a request to $name, the response is the event replying to it") ++
            Json.obj("reply" -> Json.obj("channel" -> Json.obj("$ref" -> s"#/channels/${name}_request"))))
        )
      ).flatten
      (Seq(http, ws, request).flatten, operations)
    }
    Json.obj(
      "asyncapi"           -> "3.0.0",
      "info"               -> (Json.obj(
        "title"   -> route.name,
        "version" -> route.metadata.getOrElse("version", "1.0.0")
      ) ++ (if (route.description.trim.nonEmpty) Json.obj("description" -> route.description) else Json.obj())),
      "defaultContentType" -> "application/cloudevents+json",
      "servers"            -> Json.obj(
        "http"      -> (Json.obj(
          "host"        -> host,
          "protocol"    -> (if (secured) "https" else "http"),
          "description" -> "Publish with POST, consume as ndjson or server-sent events (Accept: text/event-stream)"
        ) ++ pathname),
        "websocket" -> (Json.obj("host" -> host, "protocol" -> (if (secured) "wss" else "ws"), "description" -> "Publish and consume over one socket") ++ pathname)
      ),
      "channels"           -> JsObject(entries.flatMap(_._1)),
      "operations"         -> JsObject(entries.flatMap(_._2)),
      "components"         -> Json.obj(
        "messages" -> Json.obj(
          "cloudevent" -> Json.obj(
            "name"        -> "cloudevent",
            "title"       -> "CloudEvent",
            "contentType" -> "application/cloudevents+json",
            "payload"     -> Json.obj(
              "type"       -> "object",
              "required"   -> Json.arr("specversion", "id", "source", "type"),
              "properties" -> Json.obj(
                "specversion"     -> Json.obj("type" -> "string", "const" -> "1.0"),
                "id"              -> Json.obj("type" -> "string"),
                "source"          -> Json.obj("type" -> "string", "format" -> "uri-reference"),
                "type"            -> Json.obj("type" -> "string"),
                "subject"         -> Json.obj("type" -> "string"),
                "time"            -> Json.obj("type" -> "string", "format" -> "date-time"),
                "datacontenttype" -> Json.obj("type" -> "string"),
                "dataschema"      -> Json.obj("type" -> "string", "format" -> "uri"),
                "data"            -> Json.obj(),
                "data_base64"     -> Json.obj("type" -> "string", "contentEncoding" -> "base64")
              )
            )
          )
        )
      )
    )
  }
}
