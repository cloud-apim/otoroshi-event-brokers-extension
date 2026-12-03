package com.cloud.apim.otoroshi.extensions.eventbrokers.studio

import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.Source
import org.apache.pekko.util.ByteString
import otoroshi.actions.ApiActionContextCapable
import otoroshi.api.{Resource, WriteAction}
import otoroshi.env.Env
import otoroshi.events.{AdminApiEvent, Audit}
import otoroshi.models.ApiKey
import otoroshi.next.extensions.*
import otoroshi.security.IdGenerator
import otoroshi.utils.http.RequestImplicits.*
import otoroshi.utils.syntax.implicits.*
import play.api.Logger
import play.api.libs.json.*
import play.api.mvc.{RequestHeader, Result, Results}

import java.text.Normalizer
import scala.concurrent.{ExecutionContext, Future}
import scala.util.Try
import scala.util.control.NoStackTrace

final case class StudioApiError(status: Int, error: String, description: String) extends RuntimeException(description) with NoStackTrace {
  def result: Result = Results.Status(status)(Json.obj("error" -> error, "error_description" -> description))
}

object StudioApiError {
  def badRequest(description: String): StudioApiError = StudioApiError(400, "bad_request", description)
  def forbidden(description: String): StudioApiError  = StudioApiError(403, "forbidden", description)
  def notFound(description: String): StudioApiError   = StudioApiError(404, "not_found", description)
  def conflict(description: String): StudioApiError   = StudioApiError(409, "conflict", description)
}

/**
 * A call of the studio api, with the rights of its caller. Otoroshi checks nothing on the admin api routes of an
 * extension: the rights are the ones the generic admin api applies, read the same way. An api key gets the rights
 * of its `otoroshi-access-rights` metadata (none at all means no restriction), a call relayed by the backoffice
 * (`/bo/api/proxy`) the rights of its user, and `Otoroshi-Tenant` is the tenant the caller works in.
 */
final case class StudioApiRequest(ctx: AdminExtensionRouterContext[AdminExtensionAdminApiRoute], req: RequestHeader, apikey: ApiKey, body: JsValue)
    extends ApiActionContextCapable {
  override def apiKey: ApiKey         = apikey
  override def request: RequestHeader = req
  def param(name: String): String     = ctx.named(name).getOrElse("--")
  // the same call, made by a caller who works in another tenant
  def inTenant(tenant: String): StudioApiRequest = copy(req = req.withHeaders(req.headers.replace("Otoroshi-Tenant" -> tenant)))
  def form: JsObject                             = body match {
    case o: JsObject => o
    case JsNull      => Json.obj()
    case _           => throw StudioApiError.badRequest("the body must be a json object")
  }
}

/** the fields of an api body: absent means "keep the current value", `null` means "no value" */
object StudioForm {

  import StudioApiError.badRequest

  def has(o: JsObject, key: String): Boolean = o.value.contains(key)

  def string(o: JsObject, key: String): Option[String] = o.value.get(key).flatMap {
    case JsString(s)  => Some(s)
    case JsNumber(n)  => Some(n.toString)
    case JsBoolean(b) => Some(b.toString)
    case JsNull       => None
    case _            => throw badRequest(s"'$key' must be a string")
  }

  def boolean(o: JsObject, key: String): Option[Boolean] = o.value.get(key).flatMap {
    case JsBoolean(b)      => Some(b)
    case JsString("true")  => Some(true)
    case JsString("false") => Some(false)
    case JsNull            => None
    case _                 => throw badRequest(s"'$key' must be a boolean")
  }

  def number(o: JsObject, key: String): Option[BigDecimal] = o.value.get(key).flatMap {
    case JsNumber(n)                   => Some(n)
    case JsString(s) if s.trim.isEmpty => None
    case JsString(s)                   => Some(Try(BigDecimal(s.trim)).getOrElse(throw badRequest(s"'$key' must be a number")))
    case JsNull                        => None
    case _                             => throw badRequest(s"'$key' must be a number")
  }

  def strings(o: JsObject, key: String): Option[Seq[String]] = o.value.get(key).map {
    case JsArray(values) =>
      values.toSeq.map {
        case JsString(s) => s
        case _           => throw badRequest(s"'$key' must be an array of strings")
      }
    case JsNull          => Seq.empty
    case _               => throw badRequest(s"'$key' must be an array of strings")
  }

  def obj(o: JsObject, key: String): Option[JsObject] = o.value.get(key).flatMap {
    case v: JsObject => Some(v)
    case JsNull      => None
    case _           => throw badRequest(s"'$key' must be an object")
  }
}

/**
 * What the admin api of the studio stands on: the entities, read and written through the resource access of the
 * admin api with the rights of the caller and an audit event for every write, the routes of the api, and the
 * helpers that build ids, slugs and plugin instances (the same as in the studios of the LLM extension).
 */
abstract class StudioApiBase(env: Env) {

  import StudioApiError.*

  protected given ec: ExecutionContext = env.otoroshiExecutionContext
  protected given mat: Materializer    = env.otoroshiMaterializer
  protected given ev: Env              = env

  protected def logger: Logger

  /** where the admin api of the studio is served */
  def apiPath: String

  /** the start of the message of the audit events of its writes */
  protected def auditLabel: String

  /** the metadata naming the workspace an entity belongs to */
  protected def metaWorkspaceKey: String

  // `located`: the entity with the location its rights are checked on, when it carries none itself (a team)
  protected final class Entities(group: String, plural: String, located: JsObject => JsObject = identity) {

    private def lookup: Option[Resource] = env.allResources.resources.find(r => r.group == group && r.pluralName == plural)

    private def resource: Resource = lookup.getOrElse(throw StudioApiError(500, "internal_error", s"the resource $group/$plural is not available"))

    def idOf(entity: JsValue): String = entity.select(resource.access.idFieldName()).asOptString.getOrElse("")

    // the datastore rather than the in-memory state, so what was just written is always returned. What the caller
    // cannot read is left out, as the generic admin api does
    def all()(using call: StudioApiRequest): Future[Seq[JsObject]] = everything().map(_.filter(e => call.canUserReadJson(located(e))))

    // every entity, readable by the caller or not: only to keep what must stay unique unique
    def everything(): Future[Seq[JsObject]] = lookup match {
      case None    => Seq.empty[JsObject].vfuture
      case Some(r) => r.access.findAll(r.version.name).map(_.collect { case o: JsObject => o })
    }

    def list(wsId: String)(using call: StudioApiRequest): Future[Seq[JsObject]] = all().map(_.filter(e => metaOf(e, metaWorkspaceKey).contains(wsId)))

    def get(id: String)(using call: StudioApiRequest): Future[Option[JsObject]] = {
      val r = resource
      r.access.findOne(r.version.name, id).map(_.collect { case o: JsObject if call.canUserReadJson(located(o)) => o })
    }

    def template(params: Map[String, String] = Map.empty): JsObject = {
      val r = resource
      r.access.template(r.version.name, params, None).asOpt[JsObject].getOrElse(Json.obj())
    }

    def canWrite(entity: JsObject)(using call: StudioApiRequest): Boolean = call.canUserWriteJson(located(entity))

    def create(entity: JsObject)(using call: StudioApiRequest): Future[JsObject] = write(entity, WriteAction.Create)

    def update(entity: JsObject)(using call: StudioApiRequest): Future[JsObject] = write(entity, WriteAction.Update)

    private def write(entity: JsObject, action: WriteAction)(using call: StudioApiRequest): Future[JsObject] = {
      val r       = resource
      val version = r.version.name
      val id      = idOf(entity)
      r.access.findOne(version, id).flatMap { old =>
        (action, old) match {
          case (WriteAction.Create, Some(_))                                                => Future.failed(conflict(s"${r.singularName} '$id' already exists"))
          case (WriteAction.Update, None)                                                   => Future.failed(notFound(s"${r.singularName} '$id' not found"))
          case (WriteAction.Update, Some(o)) if !call.canUserReadJson(located(o.asObject)) => Future.failed(notFound(s"${r.singularName} '$id' not found"))
          case _ if !call.canUserWriteJson(located(entity)) || old.exists(o => !call.canUserWriteJson(located(o.asObject))) =>
            Future.failed(forbidden(s"you cannot write the ${r.singularName} '$id'"))
          case _                                                                            =>
            r.access.validateToJson(entity, r.singularName, Right(None)) match {
              case JsError(errors) =>
                Future.failed(badRequest(s"invalid ${r.singularName}: ${errors.map { case (path, errs) => s"$path ${errs.flatMap(_.messages).mkString(", ")}" }.mkString(", ")}"))
              case JsSuccess(_, _) =>
                val update = action == WriteAction.Update
                r.access.create(version, r.singularName, if (update) id.some else None, entity, action, old).flatMap {
                  case Left(err)    => Future.failed(badRequest(s"invalid ${r.singularName}: ${err.select("error_description").asOptString.orElse(err.select("error").asOptString).getOrElse(err.stringify)}"))
                  case Right(saved) =>
                    audit(s"${if (update) "UPDATE" else "CREATE"}_${r.singularName.toUpperCase}", s"$auditLabel ${if (update) "updated" else "created"} a ${r.singularName}", entity)
                    saved.asObject.vfuture
                }
            }
        }
      }
    }

    def delete(id: String)(using call: StudioApiRequest): Future[Unit] = {
      val r = resource
      r.access.findOne(r.version.name, id).flatMap {
        case Some(o) if !call.canUserReadJson(located(o.asObject))  => Future.failed(notFound(s"${r.singularName} '$id' not found"))
        case Some(o) if !call.canUserWriteJson(located(o.asObject)) => Future.failed(forbidden(s"you cannot delete the ${r.singularName} '$id'"))
        case _                                                     =>
          r.access.deleteOne(r.version.name, id, r.singularName).flatMap {
            case Left(err) => Future.failed(badRequest(s"unable to delete ${r.singularName} '$id': ${err.stringify}"))
            case Right(_)  =>
              audit(s"DELETE_${r.singularName.toUpperCase}", s"$auditLabel deleted a ${r.singularName}", Json.obj("id" -> id))
              ().vfuture
          }
      }
    }
  }

  protected def audit(action: String, message: String, meta: JsValue)(using call: StudioApiRequest): Unit =
    Audit.send(
      AdminApiEvent(env.snowflakeGenerator.nextIdStr(), env.env, Some(call.apikey), call.user, action, message, call.req.theIpAddress, call.req.theUserAgent, meta)
    )

  protected val BrokersGroup = "event-brokers.extensions.cloud-apim.com"
  protected val Routes       = new Entities("proxy.otoroshi.io", "routes")
  protected val Apikeys      = new Entities("apim.otoroshi.io", "apikeys")

  // a team has no `_loc`: it is in its tenant, and is its own team
  protected def teamLocated(team: JsObject): JsObject =
    if (team.value.contains("_loc")) team
    else team ++ Json.obj("_loc" -> Json.obj("tenant" -> team.select("tenant").asOptString.getOrElse("default"), "teams" -> Json.arr(team.select("id").asOptString.getOrElse(""))))

  protected val Teams       = new Entities("organize.otoroshi.io", "teams", teamLocated)
  protected val Connections = new Entities(BrokersGroup, "event-broker-connections")
  protected val Webhooks    = new Entities(BrokersGroup, "event-broker-webhooks")

  private val alphabet = "abcdefghijklmnopqrstuvwxyz0123456789".toCharArray.map(_.toString)

  protected def randomId(size: Int): String = IdGenerator.token(alphabet, size)

  protected def slugify(value: String): String =
    Normalizer.normalize(value.toLowerCase, Normalizer.Form.NFD).replaceAll("[\\u0300-\\u036f]", "").replaceAll("[^a-z0-9]+", "-").replaceAll("^-+|-+$", "").take(48)

  protected def metaOf(entity: JsValue, key: String): Option[String] = entity.select("metadata").select(key).asOptString

  protected def objOf(value: JsLookupResult): JsObject = value.asOpt[JsObject].getOrElse(Json.obj())

  protected def stringsOf(value: JsLookupResult): Seq[String] = value.asOpt[Seq[String]].getOrElse(Seq.empty)

  protected def optString(value: Option[String]): JsValue = value.map(JsString.apply).getOrElse(JsNull)

  protected def sequentially[A](items: Seq[A])(f: A => Future[Any]): Future[Unit] =
    items.foldLeft(().vfuture)((acc, item) => acc.flatMap(_ => f(item).map(_ => ())))

  protected def pluginsOf(route: JsObject): Seq[JsObject] = route.select("plugins").asOpt[Seq[JsObject]].getOrElse(Seq.empty)

  protected def findPlugin(route: JsObject, plugin: String): Option[JsObject] = pluginsOf(route).find(_.select("plugin").asOptString.contains(plugin))

  protected def pluginInstance(plugin: String, config: JsObject, index: JsObject = Json.obj(), enabled: Boolean = true): JsObject = Json.obj(
    "enabled"         -> enabled,
    "debug"           -> false,
    "plugin"          -> plugin,
    "include"         -> Json.arr(),
    "exclude"         -> Json.arr(),
    "config"          -> config,
    "bound_listeners" -> Json.arr(),
    "plugin_index"    -> index
  )

  protected def updatePlugin(route: JsObject, plugin: String)(f: JsObject => JsObject): JsObject =
    route ++ Json.obj("plugins" -> pluginsOf(route).map(p => if (p.select("plugin").asOptString.contains(plugin)) f(p) else p))

  protected def route(method: String, path: String, wantsBody: Boolean = false)(handle: StudioApiRequest ?=> Future[Result]): AdminExtensionAdminApiRoute =
    AdminExtensionAdminApiRoute(
      method = method,
      path = s"$apiPath$path",
      wantsBody = wantsBody,
      handle = (ctx: AdminExtensionRouterContext[AdminExtensionAdminApiRoute], req: RequestHeader, apikey: ApiKey, body: Option[Source[ByteString, ?]]) => {
        val fuBody: Future[JsValue] = body match {
          case None      => JsNull.vfuture
          case Some(src) =>
            src.runFold(ByteString.empty)(_ ++ _).map { bytes =>
              if (bytes.isEmpty) JsNull else Try(Json.parse(bytes.utf8String)).getOrElse(throw badRequest("the body is not valid json"))
            }
        }
        fuBody.flatMap(json => handle(using StudioApiRequest(ctx, req, apikey, json))).recover {
          case e: StudioApiError => e.result
          case e: Throwable      =>
            logger.error(s"error while handling ${auditLabel.toLowerCase} call $method ${req.path}", e)
            Results.InternalServerError(Json.obj("error" -> "internal_error", "error_description" -> e.getMessage))
        }
      }
    )

  protected def call(using r: StudioApiRequest): StudioApiRequest = r

  protected def ok(json: JsValue): Result = Results.Ok(json)

  // the build of the extension, when it runs from its jar
  protected val version: String = Option(getClass.getPackage).flatMap(p => Option(p.getImplementationVersion)).getOrElse("dev")
}
