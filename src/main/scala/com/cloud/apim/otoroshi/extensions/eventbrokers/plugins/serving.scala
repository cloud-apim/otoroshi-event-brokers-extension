package com.cloud.apim.otoroshi.extensions.eventbrokers.plugins

import com.cloud.apim.otoroshi.extensions.eventbrokers.*
import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.{Flow, Keep, Sink, Source}
import org.apache.pekko.util.ByteString
import otoroshi.env.Env
import otoroshi.next.models.NgRoute
import otoroshi.next.plugins.api.*
import otoroshi.next.proxy.NgProxyEngineError
import otoroshi.utils.TypedMap
import otoroshi.utils.syntax.implicits.*
import otoroshi_plugins.com.cloud.apim.otoroshi.extensions.eventbrokers.EventBrokersExtension
import play.api.http.websocket.Message
import play.api.libs.json.*
import play.api.mvc.{RequestHeader, Results}

import java.util.UUID
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Try}
import scala.util.control.NonFatal

/**
 * What the plugins serve, for one configuration (a connection, the options the route fixes and its
 * policy): the plugins bound to a single connection call it with their own, the events gateway with
 * the one of the channel a call names.
 */
object Serving {

  type Answer = Future[Either[NgProxyEngineError, BackendCallResponse]]

  private def extension(using env: Env): Either[NgProxyEngineError, EventBrokersExtension] =
    env.adminExtensions.extension[EventBrokersExtension].toRight(PluginUtils.extensionNotAvailable)

  private def leased(config: EventBrokerPluginConfig, route: NgRoute)(f: (EventBrokersExtension, ClientLease) => Answer)(using env: Env): Answer =
    extension match {
      case Left(error)      => Future.successful(Left(error))
      case Right(extension) =>
        extension.connections.acquire(config.ref, route.location) match {
          case Left(reason) => Future.successful(Left(PluginUtils.unavailable(reason)))
          case Right(lease) => f(extension, lease)
        }
    }

  /** where the traffic of a call is counted: its route, its channel, the api key of its caller */
  private def scopeOf(route: NgRoute, channel: Option[String], attrs: TypedMap, access: String): TrafficScope =
    TrafficScope(Some(route.id), channel, attrs.get(otoroshi.plugins.Keys.ApiKeyKey).map(_.clientId), Some(access))

  private def answer(result: play.api.mvc.Result): Either[NgProxyEngineError, BackendCallResponse] =
    Right(BackendCallResponse(NgPluginHttpResponse.fromResult(result), None))

  /** the events of the request published: one json line per event, in order */
  def publish(config: EventBrokerPluginConfig, request: NgPluginHttpRequest, route: NgRoute, attrs: TypedMap, channel: Option[String] = None)(using
      env: Env,
      ec: ExecutionContext,
      mat: Materializer
  ): Answer =
    if (extension.isRight && !request.hasBody) Future.successful(Left(PluginUtils.badRequest("no body provided")))
    else
      leased(config, route) { (_, lease) =>
        PluginUtils.withOptions(config, request, attrs, lease) { opts =>
          Ingest.events(config, request, route, opts).map {
            case Left(error)   =>
              lease.release()
              Left(PluginUtils.badRequest(error))
            case Right(events) =>
              // each event within the quota of the events published of the caller, when a plugin of the route says one
              val counted = events.mapAsync(1) {
                case Right(o) => MessageQuota.take(attrs, MessageQuota.Direction.Published).map(_.toLeft(o))
                case left     => Future.successful(left)
              }
              val results = PluginUtils.publishAll(lease.client, counted, opts, scopeOf(route, channel, attrs, "http")).map(result => s"${result.stringify}\n".byteString)
              answer(Results.Ok.chunked(lease.releasing(results)).as("application/x-ndjson"))
          }
        }
      }

  /** the events of the subscription, one json line each (or their data, raw) */
  def consume(config: EventBrokerPluginConfig, request: NgPluginHttpRequest, route: NgRoute, attrs: TypedMap, channel: Option[String] = None)(using
      env: Env,
      ec: ExecutionContext
  ): Answer =
    leased(config, route) { (_, lease) =>
      PluginUtils.withOptions(config, request, attrs, lease) { opts =>
        val kind = lease.client.config.kind
        OutputFormat.from(opts) match {
          case Left(error)   =>
            lease.release()
            Future.successful(Left(PluginUtils.badRequest(error)))
          case Right(format) =>
            PluginUtils.subscribe(lease.client, opts, scope = scopeOf(route, channel, attrs, "ndjson")).map {
              case Left(error)   =>
                lease.release()
                Left(error)
              case Right(events) =>
                val lines  = PluginUtils.handOver(MessageQuota.limit(attrs, events))(r => Output.ndjson(CloudEventBindings.fromMessage(r.message, kind), format)).withStreamOptions(opts)
                // an empty line from time to time, when asked: keeps idle proxies from cutting the stream
                val source = opts.select("heartbeat").asOpt[String].flatMap(_.toLongOption).filter(_ > 0) match {
                  case Some(every) => lines.keepAlive(every.millis, () => ByteString("\n"))
                  case None        => lines
                }
                answer(Results.Ok.chunked(lease.releasing(source)).as(Output.contentType(format)))
            }
        }
      }
    }

  /** the events of the subscription as server-sent events, resumed from `Last-Event-ID` where the broker replays */
  def stream(config: EventBrokerPluginConfig, request: NgPluginHttpRequest, route: NgRoute, attrs: TypedMap, channel: Option[String] = None)(using
      env: Env,
      ec: ExecutionContext
  ): Answer =
    leased(config, route) { (_, lease) =>
      PluginUtils.withOptions(config, request, attrs, lease) { opts =>
        val kind        = lease.client.config.kind
        // what a client reconnecting got last: a broker that can replay resumes right after it
        val lastEventId = request.headers
          .collectFirst { case (name, value) if name.equalsIgnoreCase("last-event-id") => value }
          .filter(_ => lease.client.capabilities.replay)
        OutputFormat.from(opts) match {
          case Left(error)   =>
            lease.release()
            Future.successful(Left(PluginUtils.badRequest(error)))
          case Right(format) =>
            PluginUtils.subscribe(lease.client, opts, SseIds.resume(kind, lastEventId), scopeOf(route, channel, attrs, "sse")).map {
              case Left(error)   =>
                lease.release()
                Left(error)
              case Right(events) =>
                val resumed   = lastEventId.flatMap(SseIds.read(kind, _)).getOrElse(Map.empty)
                val framed    = MessageQuota.limit(attrs, events).statefulMap(() => resumed)(
                  (positions, received) => {
                    val event = CloudEventBindings.fromMessage(received.message, kind)
                    val next  = SseIds.position(kind, received.message).map(positions + _).getOrElse(positions)
                    val id    = if (next.nonEmpty) SseIds.token(kind, next) else event.id
                    (next, (received, Output.sse(event, format, id)))
                  },
                  _ => None
                )
                val sse       = PluginUtils.acked(framed).withStreamOptions(opts)
                val heartbeat = opts.select("heartbeat").asOpt[String].flatMap(_.toLongOption).getOrElse(15000L)
                val source    = if (heartbeat > 0) sse.keepAlive(heartbeat.millis, () => Output.sseHeartbeat) else sse
                answer(
                  Results.Ok
                    .chunked(lease.releasing(source))
                    .as("text/event-stream")
                    // no proxy on the way should keep events in a buffer
                    .withHeaders("Cache-Control" -> "no-cache", "X-Accel-Buffering" -> "no")
                )
            }
        }
      }
    }

  private def error(status: Int, code: String, message: String): NgProxyEngineError =
    NgProxyEngineError.NgResultProxyEngineError(Results.Status(status)(Json.obj("error" -> code, "error_description" -> message)))

  /**
   * Request-reply: the body of the call is published as an event (as the ingester reads it) with the
   * `correlationid` and `replyto` extensions, and the response is the data of the reply, the event
   * published where `replyto` says with the same `correlationid`.
   *
   * Options: `reply_to` (required: where the replies go, given to the service in `replyto`),
   * `reply_options` (json: how to read them, `{"topic": <reply_to>}` by default), `timeout` (millis, 10000).
   * A reply may say its http status in a `status` extension.
   */
  def requestReply(config: EventBrokerPluginConfig, request: NgPluginHttpRequest, route: NgRoute, attrs: TypedMap, channel: Option[String] = None)(using
      env: Env,
      ec: ExecutionContext,
      mat: Materializer
  ): Answer =
    leased(config, route) { (extension, lease) =>
      PluginUtils.withOptions(config, request, attrs, lease) { opts =>
        val replyTo      = opts.select("reply_to").asOpt[String].filter(_.trim.nonEmpty)
        val replyOptions = opts
          .select("reply_options")
          .asOpt[String]
          .flatMap(s => Try(Json.parse(s).as[JsObject]).toOption)
          .orElse(opts.select("reply_options").asOpt[JsObject])
          .orElse(replyTo.map(r => Json.obj("topic" -> r)))
        val timeout      = opts.select("timeout").asOpt[String].flatMap(_.toLongOption).getOrElse(10000L).millis
        (replyTo, replyOptions) match {
          case (None, _) | (_, None)               =>
            lease.release()
            Future.successful(Left(PluginUtils.badRequest("reply_to is required: where the service answering sends its replies")))
          case (Some(replyTo), Some(replyOptions)) =>
            single(config, request, route, opts, attrs).andThen { case Failure(_) => lease.release() }.flatMap {
              case Left(refused)   =>
                lease.release()
                Future.successful(Left(refused))
              case Right(outgoing) =>
                val correlationId = UUID.randomUUID().toString
                // the replies are only read for a request that goes out
                extension.replies.expect(lease.client, replyOptions, correlationId, timeout) match {
                  case Left(why)                =>
                    lease.release()
                    Future.successful(Left(error(503, "too_many_reply_destinations", why)))
                  case Right((listener, reply)) =>
                    val event     = outgoing.event.copy(extensions = outgoing.event.extensions ++ Map("correlationid" -> JsString(correlationId), "replyto" -> JsString(replyTo)))
                    // the fields of the brokers that have them
                    val routing   = outgoing.routing ++ Map("reply_to" -> replyTo, "correlation_id" -> correlationId, "response_topic" -> replyTo)
                    // a broker that replays reads the replies from before they could be read
                    val ready     = if (ReplyListener.fromDate(lease.client)) Future.unit else listener.whenReady(timeout)
                    val published = ready.flatMap { _ =>
                      lease.releasing(PluginUtils.publishAll(lease.client, Source.single(Right(Outgoing(event, routing))), opts, scopeOf(route, channel, attrs, "request")).runWith(Sink.head))
                    }
                    answerWith(reply, published, correlationId, listener)
                }
            }
        }
      }
    }

  /** the event of a request, the first of its body: under the rules of the call, and within the quota of its caller */
  private def single(config: EventBrokerPluginConfig, request: NgPluginHttpRequest, route: NgRoute, opts: JsObject, attrs: TypedMap)(using
      env: Env,
      ec: ExecutionContext,
      mat: Materializer
  ): Future[Either[NgProxyEngineError, Outgoing]] =
    Ingest.events(config, request, route, opts).flatMap {
      case Left(why)     => Future.successful(Left(PluginUtils.badRequest(why)))
      case Right(events) =>
        events.runWith(Sink.headOption).flatMap {
          case None                  => Future.successful(Left(PluginUtils.badRequest("no event in the request")))
          case Some(Left(why))       => Future.successful(Left(PluginUtils.badRequest(why)))
          case Some(Right(outgoing)) =>
            MessageQuota.take(attrs, MessageQuota.Direction.Published).map(_.map(reason => error(429, "quota_exceeded", reason)).toLeft(outgoing))
        }
    }

  /** once the request is published, the data of its reply */
  private def answerWith(reply: Future[CloudEvent], published: Future[JsObject], correlationId: String, listener: ReplyListener)(using ec: ExecutionContext): Answer =
    published
      .flatMap { result =>
        if (!(result \ "published").asOpt[Boolean].contains(true)) {
          listener.forget(correlationId)
          Future.successful(Left(error(502, "publish_error", (result \ "error_description").asOpt[String].getOrElse("the request could not be published"))))
        } else
          reply.map { event =>
            val status = event.extension("status").flatMap(_.toIntOption).getOrElse(200)
            val body   = event.data.getOrElse(ByteString.empty)
            answer(Results.Status(status)(body).as(event.datacontenttype.getOrElse("application/octet-stream")).withHeaders("X-Correlation-Id" -> correlationId))
          }
      }
      .recover {
        case e: java.util.concurrent.TimeoutException => Left(error(504, "no_reply", e.getMessage))
        case NonFatal(e)                              => Left(error(502, "request_reply_error", ConnectionManager.describe(e)))
      }

  /**
   * A websocket: what the client sends is published with `in`, what the subscription of `out` delivers
   * is sent to the client. A side without a configuration is not used.
   */
  def websocket(in: Option[EventBrokerPluginConfig], out: Option[EventBrokerPluginConfig], request: RequestHeader, route: NgRoute, attrs: TypedMap, channel: Option[String] = None)(using
      env: Env,
      ec: ExecutionContext
  ): Future[Either[NgProxyEngineError, Flow[Message, Message, ?]]] =
    extension match {
      case Left(error)      => error.leftf
      case Right(extension) =>
        def lease(config: Option[EventBrokerPluginConfig]): Either[Unavailability, Option[ClientLease]] =
          config match {
            case None    => Right(None)
            case Some(c) => extension.connections.acquire(c.ref, route.location).map(Some(_))
          }
        (lease(in), lease(out)) match {
          case (Left(reason), leaseOut)          =>
            leaseOut.foreach(_.foreach(_.release()))
            PluginUtils.unavailable(reason).leftf
          case (leaseIn, Left(reason))           =>
            leaseIn.foreach(_.foreach(_.release()))
            PluginUtils.unavailable(reason).leftf
          case (Right(leaseIn), Right(leaseOut)) =>
            val httpRequest        = NgPluginHttpRequest.fromRequest(request)
            def releaseAll(): Unit = {
              leaseIn.foreach(_.release())
              leaseOut.foreach(_.release())
            }
            // both sides read the same query: an option is refused when no side in use allows it, and each
            // side gets what it allows
            val sides              = in.toSeq ++ out.toSeq
            val refused            = sides.flatMap(c => CallOptions.asked(c, httpRequest).keys).distinct.filterNot(k => sides.exists(c => CallOptions.allows(c, k))).sorted
            def side(config: Option[EventBrokerPluginConfig]): Either[String, JsObject] =
              config.map(c => CallOptions.resolve(c, httpRequest, attrs, onlyAllowed = true)).getOrElse(Right(Json.obj()))
            if (refused.nonEmpty) {
              releaseAll()
              PluginUtils.badRequest(s"the caller cannot set ${refused.map(o => s"'$o'").mkString(", ")}").leftf
            } else {
              (side(in), side(out)) match {
                case (Left(error), _)                =>
                  releaseAll()
                  PluginUtils.badRequest(error).leftf
                case (_, Left(error))                =>
                  releaseAll()
                  PluginUtils.badRequest(error).leftf
                case (Right(optsIn), Right(optsOut)) =>
                  session(route, scopeOf(route, channel, attrs, "websocket"), in.getOrElse(EventBrokerPluginConfig.default), leaseIn, leaseOut, optsIn, optsOut, () => releaseAll(), attrs)
              }
            }
        }
    }

  /**
   * a frame to publish: a text frame holding a structured cloudevent is that event, anything else is
   * the data of an event (its content type from the `content-type` option, or guessed from the frame)
   */
  private def incoming(message: Message, data: ByteString, contentType: Option[String], defaults: CloudEvent): Outgoing = {
    val isText = message.isInstanceOf[play.api.http.websocket.TextMessage]
    contentType.map(CloudEvent.mediaType) match {
      case Some(Ingest.LegacyContentType) =>
        Try(Json.parse(data.toArray)).toOption.map(json => CloudEvent.fromLegacy(json, defaults)).map(Outgoing(_, _)).getOrElse(Outgoing(defaults.copy(data = Some(data))))
      case _                              =>
        val structured = if (isText && data.headOption.contains('{'.toByte)) Try(Json.parse(data.toArray)).toOption.flatMap(j => CloudEvent.read(j).toOption) else None
        structured.map(Outgoing(_)).getOrElse {
          val guessed = if (!isText) "application/octet-stream" else if (Try(Json.parse(data.toArray)).isSuccess) "application/json" else "text/plain"
          Outgoing(defaults.copy(datacontenttype = Some(contentType.getOrElse(guessed)), data = Some(data)))
        }
    }
  }

  private def session(
      route: NgRoute,
      scope: TrafficScope,
      in: EventBrokerPluginConfig,
      leaseIn: Option[ClientLease],
      leaseOut: Option[ClientLease],
      optsIn: JsObject,
      optsOut: JsObject,
      releaseAll: () => Unit,
      // the attributes of the call: the quotas of its events (MessageQuota)
      attrs: TypedMap
  )(using env: Env, ec: ExecutionContext): Future[Either[NgProxyEngineError, Flow[Message, Message, ?]]] = {
    given Materializer           = env.otoroshiMaterializer
    val contentTypeOpt           = optsIn.select("content-type").asOpt[String]
    // acks=client: an event is acked when the client says so, with {"ack": "<id>"}, and no more than
    // max_in_flight events wait for theirs
    val clientAcks               = optsOut.select("acks").asOpt[String].contains("client")
    val inFlight                 = new InFlight(optsOut.select("max_in_flight").asOpt[String].flatMap(_.toIntOption).filter(_ > 0).getOrElse(100))
    // publish_results=true: every publish is answered with a frame, the result of PublishResult
    val publishResults           = optsIn.select("publish_results").asOpt[String].contains("true")
    val (results, resultsSource) = Source.queue[Message](1024).preMaterialize()
    val events: Future[Either[NgProxyEngineError, Source[Message, ?]]] = leaseOut match {
      // nothing to consume: the socket stays open for what the client publishes
      case None        => Future.successful(Right(Source.maybe[Message]))
      case Some(lease) =>
        OutputFormat.from(optsOut) match {
          case Left(error)   => Future.successful(Left(PluginUtils.badRequest(error)))
          case Right(format) =>
            val kind = lease.client.config.kind
            PluginUtils.subscribe(lease.client, optsOut, scope = scope).map(_.map { subscribed =>
              val received = MessageQuota.limit(attrs, subscribed)
              val frames =
                if (clientAcks)
                  received.mapAsync(1) { r =>
                    val event = CloudEventBindings.fromMessage(r.message, kind)
                    inFlight.add(event.id, r).map(_ => Output.websocket(event, format))
                  }
                else PluginUtils.handOver(received)(r => Output.websocket(CloudEventBindings.fromMessage(r.message, kind), format))
              lease.releasing(frames.withStreamOptions(optsOut))
            })
        }
    }
    events.map {
      case Left(error) =>
        releaseAll()
        Left(error)
      case Right(out)  =>
        // one message at a time: a client sending faster than the broker takes waits for it
        val sink = Flow[Message]
          .mapAsync(1)(message => WebsocketMessage.PlayMessage(message).bytes().map(data => (message, data)))
          .mapAsync(1) { (message, data) =>
            InFlight.acks(message, data) match {
              case Some(ids) if clientAcks =>
                ids.foreach(inFlight.ack)
                Future.unit
              case _                       =>
                val outgoing = incoming(message, data, contentTypeOpt, Ingest.defaults(route, optsIn))
                CallOptions.check(in, outgoing.routing) match {
                  case Some(error) => reply(results, publishResults, Json.obj("published" -> false, "error" -> "invalid_event", "error_description" -> error))
                  case None        =>
                    leaseIn match {
                      case None        => Future.unit
                      case Some(lease) => MessageQuota.take(attrs, MessageQuota.Direction.Published).flatMap {
                       case Some(reason) => reply(results, publishResults, Json.obj("published" -> false, "error" -> "quota_exceeded", "error_description" -> reason, "id" -> outgoing.event.id))
                       case None =>
                        val brokerMessage = CloudEventBindings.toMessage(outgoing.event, lease.client.config.kind, outgoing.routing, lease.client.capabilities.headers)
                        val published     = Future.fromTry(Try(lease.client.publish(Seq(brokerMessage), optsIn))).flatten.recover { case NonFatal(e) => Seq(PublishResult.failed(e)) }
                        Traffic
                          .of(env)
                          .map(_.publishing(lease.client, scope, TrafficScope.topicOf(optsIn), Seq(EventFacts.of(outgoing.event, brokerMessage.data.size.toLong)))(published))
                          .getOrElse(published)
                          .flatMap(r => reply(results, publishResults, r.headOption.map(_.json).getOrElse(Json.obj()) ++ Json.obj("id" -> outgoing.event.id)))
                      }
                    }
                }
            }
          }
          .toMat(Sink.ignore)(Keep.right)
          .mapMaterializedValue { done =>
            done.onComplete { _ =>
              leaseIn.foreach(_.release())
              results.complete()
            }
            done
          }
        Right(Flow.fromSinkAndSource[Message, Message](sink, out.merge(resultsSource, eagerComplete = true)))
    }
  }

  private def reply(results: org.apache.pekko.stream.BoundedSourceQueue[Message], enabled: Boolean, json: JsObject): Future[Unit] = {
    if (enabled) results.offer(play.api.http.websocket.TextMessage(Json.stringify(json)))
    Future.unit
  }
}

/**
 * The events sent to a websocket client that acks them itself: at most `max` wait for their ack, the
 * next one waits for room. Acked events are acked to the broker; the others are left to it (delivered
 * again, at least once).
 */
final class InFlight(max: Int) {

  private val waitingForAck  = scala.collection.mutable.LinkedHashMap.empty[String, ReceivedEvent]
  private val waitingForRoom = scala.collection.mutable.Queue.empty[(String, ReceivedEvent, scala.concurrent.Promise[Unit])]

  def add(id: String, event: ReceivedEvent): Future[Unit] = synchronized {
    if (waitingForAck.size < max) {
      waitingForAck.put(id, event)
      Future.unit
    } else {
      val room = scala.concurrent.Promise[Unit]()
      waitingForRoom.enqueue((id, event, room))
      room.future
    }
  }

  def ack(id: String): Unit = {
    val acked = synchronized {
      val event = waitingForAck.remove(id)
      while (waitingForAck.size < max && waitingForRoom.nonEmpty) {
        val (next, nextEvent, room) = waitingForRoom.dequeue()
        waitingForAck.put(next, nextEvent)
        room.trySuccess(())
      }
      event
    }
    acked.foreach(_.ack())
  }
}

object InFlight {

  /** the ids of an ack frame: `{"ack": "<id>"}` or `{"ack": ["<id>", ...]}` */
  def acks(message: Message, data: ByteString): Option[Seq[String]] = message match {
    case _: play.api.http.websocket.TextMessage if data.headOption.contains('{'.toByte) =>
      Try(Json.parse(data.toArray)).toOption.flatMap { json =>
        (json \ "ack").toOption.flatMap {
          case JsString(id) => Some(Seq(id))
          case JsArray(ids) => Some(ids.toSeq.flatMap(_.asOpt[String]))
          case _            => None
        }
      }
    case _ => None
  }
}
