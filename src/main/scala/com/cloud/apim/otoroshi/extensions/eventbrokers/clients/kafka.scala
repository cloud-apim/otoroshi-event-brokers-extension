package com.cloud.apim.otoroshi.extensions.eventbrokers.clients

import com.cloud.apim.otoroshi.extensions.eventbrokers.entities.{EventBrokerConnection, InvalidConnectionSettings, KafkaProperties, KafkaSettings}
import com.cloud.apim.otoroshi.extensions.eventbrokers.*
import org.apache.kafka.clients.admin.{Admin, AdminClientConfig, DescribeClusterOptions, OffsetSpec}
import org.apache.kafka.clients.consumer.{ConsumerConfig, ConsumerRecord}
import org.apache.kafka.clients.producer.{Callback, Producer, ProducerConfig, ProducerRecord, RecordMetadata}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.header.internals.{RecordHeader, RecordHeaders}
import org.apache.kafka.common.header.{Header, Headers}
import org.apache.kafka.common.serialization.{ByteArrayDeserializer, ByteArraySerializer}
import org.apache.pekko.kafka.ConsumerMessage
import org.apache.pekko.kafka.ConsumerMessage.CommittableOffset
import org.apache.pekko.kafka.scaladsl.{Committer, Consumer}
import org.apache.pekko.kafka.{CommitterSettings, ConsumerSettings, ProducerSettings, Subscriptions}
import org.apache.pekko.stream.scaladsl.{Keep, Source}
import org.apache.pekko.stream.{Materializer, QueueOfferResult}
import org.apache.pekko.util.ByteString
import otoroshi.env.Env
import otoroshi.utils.syntax.implicits.*
import play.api.libs.json.{JsObject, Json}

import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.jdk.CollectionConverters.*
import scala.jdk.FutureConverters.*
import scala.util.Try
import scala.util.control.NonFatal

object KafkaBrokerClient {

  // a line break would end the value
  private def quoted(value: String): String =
    "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n").replace("\r", "\\r") + "\""

  private def loginModule(mechanism: String): String = mechanism match {
    case "PLAIN"                         => "org.apache.kafka.common.security.plain.PlainLoginModule"
    case m if m.startsWith("SCRAM-")     => "org.apache.kafka.common.security.scram.ScramLoginModule"
    case "OAUTHBEARER"                   => "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule"
    case _                               => "com.sun.security.auth.module.Krb5LoginModule"
  }

  /**
   * the client properties of the security protocol: sasl, and tls with the certificates of the store
   * as pem (kafka reads them inline, no file), or the key stores given as files. the raw `properties`
   * of the connection come last, checked again: a value may come from a vault, or be older than the check
   */
  def properties(settings: KafkaSettings): Map[String, String] = {
    val refused  =
      settings.sasl.jaasConfig.flatMap(KafkaProperties.refusedJaas).map(e => s"sasl.jaas_config: $e").toSeq ++
        settings.properties.toSeq.sortBy(_._1).flatMap((name, value) => KafkaProperties.refused(name, value).map(e => s"properties.$name: $e"))
    if (refused.nonEmpty) throw new InvalidConnectionSettings(refused)
    val protocol = settings.securityProtocol
    val sasl     =
      if (!protocol.startsWith("SASL_")) Map.empty
      else
        Map(
          "sasl.mechanism"   -> settings.sasl.mechanism,
          "sasl.jaas.config" -> settings.sasl.jaasConfig.getOrElse(
            s"${loginModule(settings.sasl.mechanism)} required username=${quoted(settings.sasl.username.getOrElse(""))} password=${quoted(settings.sasl.password.getOrElse(""))};"
          )
        )
    val tls      = settings.tls
    val ssl      =
      if (!protocol.endsWith("SSL")) Map.empty
      else {
        val files    = (tls.keystorePath, tls.truststorePath, tls.storePassword) match {
          case (Some(keystore), Some(truststore), Some(password)) =>
            Map(
              "ssl.keystore.location"   -> keystore,
              "ssl.keystore.password"   -> password,
              "ssl.key.password"        -> password,
              "ssl.truststore.location" -> truststore,
              "ssl.truststore.password" -> password
            )
          case _                                                  => Map.empty
        }
        val store    =
          if (!tls.tls.enabled) Map.empty
          else {
            val material = TlsMaterial.resolve(tls.tls)
            material.clientChainPem.zip(material.clientKeyPem).toSeq.flatMap { (chain, key) =>
              Seq("ssl.keystore.type" -> "PEM", "ssl.keystore.certificate.chain" -> chain, "ssl.keystore.key" -> key)
            }.toMap ++ material.trustedPem.toSeq.flatMap(pem => Seq("ssl.truststore.type" -> "PEM", "ssl.truststore.certificates" -> pem)).toMap
          }
        val hostname = if (tls.tls.hostnameVerification) Map.empty else Map("ssl.endpoint.identification.algorithm" -> "")
        files ++ store ++ hostname
      }
    Map("security.protocol" -> protocol) ++ sasl ++ ssl ++ settings.properties
  }
}

class KafkaBrokerClient(val config: EventBrokerConnection, settings: KafkaSettings, env: Env) extends EventBrokerClient with BlockingIo {


  // the certificates are read from the store: only computed in start
  private lazy val properties: Map[String, String] = KafkaBrokerClient.properties(settings)

  private lazy val producerSettings = ProducerSettings
    .create(env.analyticsActorSystem, new ByteArraySerializer(), new ByteArraySerializer())
    // send blocks while it looks the topic up: not for a minute, and never on otoroshi's threads
    .withProperty(ProducerConfig.MAX_BLOCK_MS_CONFIG, "10000")
    .withProperties(settings.producer.properties)
    // the raw properties still come last
    .withProperties(properties)
    .withBootstrapServers(settings.bootstrapServers.mkString(","))

  private lazy val consumerSettings = ConsumerSettings
    .create(env.analyticsActorSystem, new ByteArrayDeserializer(), new ByteArrayDeserializer())
    // once the source stops, the consumer stays up this long for the last commits to go through. it
    // keeps its partitions meanwhile: the default 30 seconds would hold the next subscriber of the group
    .withStopTimeout(2.seconds)
    .withProperties(properties)
    .withBootstrapServers(settings.bootstrapServers.mkString(","))

  private val producerRef = new AtomicReference[Option[Producer[Array[Byte], Array[Byte]]]](None)
  private val adminRef    = new AtomicReference[Option[Admin]](None)

  private def producer: Producer[Array[Byte], Array[Byte]] =
    producerRef.get().getOrElse(throw new IllegalStateException("the kafka client is not started"))

  private def admin: Admin = adminRef.get().getOrElse(throw new IllegalStateException("the kafka client is not started"))

  override val capabilities: BrokerCapabilities = BrokerCapabilities(acks = true, groups = true, replay = true, keys = true, headers = true)

  /** the committed offsets of the group against the end of each partition */
  override def lag(group: String, topics: Seq[String])(using env: Env, ec: ExecutionContext): Future[Option[JsObject]] = Future {
    val committed  = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS).asScala.toMap
      .collect { case (tp, offset) if offset != null && (topics.isEmpty || topics.contains(tp.topic())) => tp -> offset.offset() }
    val ends       =
      if (committed.isEmpty) Map.empty[TopicPartition, Long]
      else admin.listOffsets(committed.keys.map(tp => tp -> OffsetSpec.latest()).toMap.asJava).all().get(10, TimeUnit.SECONDS).asScala.toMap.view.mapValues(_.offset()).toMap
    val partitions = committed.toSeq.sortBy((tp, _) => (tp.topic(), tp.partition())).map { (tp, offset) =>
      val end = ends.getOrElse(tp, offset)
      Json.obj("topic" -> tp.topic(), "partition" -> tp.partition(), "committed" -> offset, "end" -> end, "lag" -> math.max(0L, end - offset))
    }
    Some(Json.obj("group" -> group, "lag" -> partitions.map(p => (p \ "lag").as[Long]).sum, "partitions" -> partitions))
  }(using io)

  override def start()(using env: Env, ec: ExecutionContext): Future[Unit] = Future {
    rememberIo(ec)
    val adminProperties = new java.util.Properties()
    properties.foreach((k, v) => adminProperties.put(k, v))
    adminProperties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, settings.bootstrapServers.mkString(","))
    adminRef.set(Some(Admin.create(adminProperties)))
    producerRef.set(Some(producerSettings.createKafkaProducer()))
  }.flatMap(_ => healthcheck())

  // the producer connects lazily and silently retries forever: asking the cluster who it is tells
  // whether the brokers can actually be reached
  override def healthcheck()(using env: Env, ec: ExecutionContext): Future[Unit] = Future {
    admin
      .describeCluster(new DescribeClusterOptions().timeoutMs(10000))
      .clusterId()
      .get(10, TimeUnit.SECONDS)
    ()
  }

  def close()(using env: Env, ec: ExecutionContext): Future[Unit] = Future {
    producerRef.getAndSet(None).foreach(p => Try(p.close(java.time.Duration.ofSeconds(5))))
    adminRef.getAndSet(None).foreach(a => Try(a.close(java.time.Duration.ofSeconds(5))))
  }

  private def noTopic = new IllegalArgumentException("no topic: none in the call, and the connection has no default_topic")

  private def buildHeaders(message: BrokerMessage): Headers =
    new RecordHeaders(message.headers.map((key, value) => new RecordHeader(key, value.byteString.toArray): Header).toArray)

  private def send(event: BrokerMessage, opts: JsObject): Future[RecordMetadata] = {
    val promise = Promise[RecordMetadata]()
    try {
      val topic     = event.metadata.get("topic").orElse(opts.select("topic").asOpt[String]).orElse(settings.defaultTopic).getOrElse(throw noTopic)
      val key       = event.key.orElse(event.metadata.get("key").map(_.byteString)).orElse(opts.select("key").asOpt[String].map(_.byteString))
      val partition = event.metadata.get("partition").orElse(opts.select("partition").asOpt[String]).map(_.toInt)
      val timestamp = event.metadata.get("timestamp").orElse(opts.select("timestamp").asOpt[String]).map(_.toLong)
      val record    = new ProducerRecord[Array[Byte], Array[Byte]](
        topic,
        partition.map(Integer.valueOf).orNull,
        timestamp.map(java.lang.Long.valueOf).orNull,
        key.map(_.toArray).orNull,
        event.data.toArray,
        buildHeaders(event)
      )
      producer.send(
        record,
        new Callback {
          override def onCompletion(metadata: RecordMetadata, exception: Exception): Unit =
            if (exception != null) promise.tryFailure(exception) else promise.trySuccess(metadata)
        }
      )
    } catch {
      case NonFatal(e) => promise.tryFailure(e)
    }
    promise.future
  }

  // send is called in order on one thread: the records keep their order in each partition
  override def publish(events: Seq[BrokerMessage], opts: JsObject)(using env: Env, ec: ExecutionContext): Future[Seq[PublishResult]] =
    Future(events.map(event => send(event, opts)))(using io).flatMap { sent =>
      Future.sequence(sent.map { result =>
        result
          .map { rm =>
            PublishResult.ok(
              Json.obj(
                "topic"                 -> rm.topic(),
                "offset"                -> rm.offset(),
                "partition"             -> rm.partition(),
                "timestamp"             -> rm.timestamp(),
                "serialized_key_size"   -> rm.serializedKeySize(),
                "serialized_value_size" -> rm.serializedValueSize()
              )
            )
          }
          .recover { case NonFatal(e) => PublishResult.failed(e) }
      })
    }

  private def toEvent(rec: ConsumerRecord[Array[Byte], Array[Byte]]): BrokerMessage =
    BrokerMessage(
      key = Option(rec.key()).map(v => ByteString(v)),
      data = Option(rec.value()).map(v => ByteString(v)).getOrElse(ByteString.empty),
      headers = rec.headers().asScala.toSeq.map(header => (header.key(), Option(header.value()).map(v => ByteString(v).utf8String).getOrElse(""))).toMap,
      metadata = Map(
        "provider"              -> "kafka",
        "topic"                 -> rec.topic(),
        "offset"                -> rec.offset().toString,
        "partition"             -> rec.partition().toString,
        "timestamp"             -> rec.timestamp().toString,
        "timestamp_type"        -> rec.timestampType().name,
        "serialized_key_size"   -> rec.serializedKeySize().toString,
        "serialized_value_size" -> rec.serializedValueSize().toString
      )
    )

  /** what to read: whole topics through the group, or explicit partitions from a position */
  private def subscription(topics: Seq[String], spec: SubscriptionSpec)(using ec: ExecutionContext): Future[org.apache.pekko.kafka.Subscription] = {
    val partition = spec.options.select("partition").asOpt[String].map(_.toInt)
    if (spec.from == StartFrom.Latest || spec.from == StartFrom.Earliest) {
      partition match {
        case None    => Future.successful(Subscriptions.topics(topics.toSet))
        case Some(p) => Future.successful(Subscriptions.assignment(topics.map(t => new TopicPartition(t, p)).toSet))
      }
    } else {
      admin.describeTopics(topics.asJava).allTopicNames().toCompletionStage.asScala.map { descriptions =>
        val partitions = descriptions.asScala.toSeq
          .flatMap { (topic, description) =>
            description.partitions().asScala.map(p => new TopicPartition(topic, p.partition()))
          }
          .filter(tp => partition.forall(_ == tp.partition()))
        spec.from match {
          case StartFrom.Offset(offset)  => Subscriptions.assignmentWithOffset(partitions.map(tp => (tp, offset)).toMap)
          case StartFrom.Timestamp(time) => Subscriptions.assignmentOffsetsForTimes(partitions.map(tp => (tp, time)).toMap)
          case _                         => Subscriptions.assignment(partitions.toSet)
        }
      }
    }
  }

  // https://pekko.apache.org/docs/pekko-connectors-kafka/current/consumer.html
  override def subscribe(spec: SubscriptionSpec)(using env: Env, ec: ExecutionContext): Future[Source[ReceivedEvent, ?]] = {
    val topics   = (if (spec.topics.isEmpty) settings.defaultTopic.toSeq else spec.topics).flatMap(_.split(",").map(_.trim)).filter(_.nonEmpty)
    if (topics.isEmpty) Future.failed(noTopic) else subscribeTo(topics, spec)
  }

  // the consumer itself is only created once the source runs, and stopped with it
  private def subscribeTo(topics: Seq[String], spec: SubscriptionSpec)(using env: Env, ec: ExecutionContext): Future[Source[ReceivedEvent, ?]] = {
    val offsetTo = spec.options.select("offset_to").asOpt[String].map(_.toLong)
    // without a group, a group of its own: the subscriber gets every event, and nothing it commits matters
    val groupId  = spec.group.getOrElse(s"otoroshi-${UUID.randomUUID()}")
    val local    = consumerSettings
      .withGroupId(groupId)
      .withProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, if (spec.from.fromEarliest) "earliest" else "latest")
      // at most once in a group: committed as read. otherwise only what is acked is committed
      .withProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, (spec.group.isDefined && spec.delivery == DeliveryMode.AtMostOnce).toString)
      .applyOnWithOpt(spec.options.select("client_id").asOpt[String])((s, id) => s.withClientId(id))
      .applyOnWithOpt(spec.options.select("group_instance_id").asOpt[String])((s, id) => s.withGroupInstanceId(id))
    val events: Future[Source[ReceivedEvent, ?]] = spec.from match {
      // resuming: right after the positions given, the partitions they do not name where the call starts
      case StartFrom.Positions(positions, _) =>
        val resumeAt = (assigned: Set[TopicPartition]) =>
          Future.successful(assigned.flatMap(tp => positions.get(s"${tp.topic()}:${tp.partition()}").flatMap(_.toLongOption).map(offset => tp -> (offset + 1L))).toMap)
        val all      = Subscriptions.topics(topics.toSet)
        Future.successful(spec.delivery match {
          case DeliveryMode.AtMostOnce  =>
            Consumer.plainPartitionedManualOffsetSource(local, all, resumeAt).flatMapMerge(1024, _._2).map(rec => ReceivedEvent.unacked(toEvent(rec)))
          case DeliveryMode.AtLeastOnce =>
            committed(Consumer.committablePartitionedManualOffsetSource(local, all, resumeAt).flatMapMerge(1024, _._2))
        })
      case _                              =>
        subscription(topics, spec).map { sub =>
          spec.delivery match {
            case DeliveryMode.AtMostOnce  => Consumer.plainSource(local, sub).map(rec => ReceivedEvent.unacked(toEvent(rec)))
            case DeliveryMode.AtLeastOnce => committed(Consumer.committableSource(local, sub))
          }
        }
    }
    events.map { source =>
      offsetTo match {
        case None     => source
        case Some(to) => source.takeWhile(_.message.metadata.get("offset").exists(_.toLong <= to), false)
      }
    }
  }

  /** at least once: the acks go through a committer, in batches; once the subscription ends, what is left is committed */
  private def committed(messages: Source[ConsumerMessage.CommittableMessage[Array[Byte], Array[Byte]], ?])(using env: Env): Source[ReceivedEvent, ?] = {
    given Materializer = env.otoroshiMaterializer
    val (acks, _) = Source
      .queue[CommittableOffset](10000)
      .toMat(Committer.sink(CommitterSettings(env.analyticsActorSystem).withMaxBatch(100).withMaxInterval(1.second)))(Keep.both)
      .run()
    // the consumer stays up a while after the source stops (stop-timeout) to let these commits through
    Subscribed(
      messages.map { message =>
        new ReceivedEvent(
          toEvent(message.record),
          () =>
            acks.offer(message.committableOffset) match {
              case QueueOfferResult.Enqueued => Future.unit
              case other                     => Future.failed(new IllegalStateException(s"could not ack kafka offset ${message.record.offset()}: $other"))
            }
        )
      }
    )(() => acks.complete())
  }
}
