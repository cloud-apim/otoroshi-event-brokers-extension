package com.cloud.apim.otoroshi.extensions.eventbrokers.entities

import io.lettuce.core.RedisURI
import org.apache.activemq.artemis.api.core.client.ActiveMQClient
import otoroshi.events.{KafkaConfig, PulsarConfig, SaslConfig}
import otoroshi.utils.http.MtlsConfig
import play.api.libs.json.*

import scala.collection.mutable
import scala.util.Try

/** what is wrong with the settings of a connection, one message per field */
final class InvalidConnectionSettings(val errors: Seq[String])
    extends IllegalArgumentException(s"invalid settings: ${errors.mkString(", ")}")

/**
 * Reads one json object field by field, and collects what is wrong (with the path of the field)
 * instead of stopping at the first error. Fields it was not asked for are errors too: a typo, or a
 * field of an older format, must not be silently ignored.
 */
private[entities] final class Fields(json: JsObject, path: String, errors: mutable.ListBuffer[String]) {

  private val seen = mutable.Set.empty[String]

  private def at(key: String): String = if (path.isEmpty) key else s"$path.$key"

  def error(key: String, message: String): Unit = errors += s"${at(key)}: $message"

  /** fields accepted and not read: what another variant of the object uses */
  def allow(keys: String*): Unit = seen ++= keys

  /** a value that will come from a vault: its format can only be checked once resolved */
  private def isSecretRef(value: JsValue): Boolean = value match {
    case JsString(s) => Fields.isSecretRef(s)
    case _           => false
  }

  def opt[A](key: String)(using reads: Reads[A]): Option[A] = {
    seen += key
    json.value.get(key) match {
      case None | Some(JsNull) => None
      case Some(value)         =>
        value.validate[A] match {
          case JsSuccess(a, _) => Some(a)
          case JsError(errs)   =>
            error(key, errs.flatMap(_._2).flatMap(_.messages).distinct.mkString(", ").replace("error.expected.", "expected "))
            None
        }
    }
  }

  def get[A](key: String, default: => A)(using Reads[A]): A = opt[A](key).getOrElse(default)

  def required[A](key: String)(using Reads[A]): Option[A] = {
    val present = json.value.get(key).exists(_ != JsNull)
    val value   = opt[A](key)
    if (!present) error(key, "required")
    value
  }

  def requiredString(key: String): Option[String] = required[String](key).filter { s =>
    if (s.trim.isEmpty) error(key, "must not be empty")
    s.trim.nonEmpty
  }

  def optString(key: String): Option[String] = opt[String](key).filter(_.trim.nonEmpty)

  def oneOf(key: String, default: String, values: Seq[String]): String = {
    val value = get[String](key, default)
    if (!values.contains(value)) error(key, s"must be one of ${values.mkString(", ")}")
    value
  }

  def intIn(key: String, default: Int, min: Int, max: Int): Int = {
    val value = get[Int](key, default)
    if (value < min || value > max) error(key, s"must be between $min and $max")
    value
  }

  /** checks a value, unless it comes from a vault */
  def check(key: String, valid: Boolean, message: => String): Unit =
    if (!json.value.get(key).exists(isSecretRef) && !valid) error(key, message)

  def obj[A](key: String)(f: Fields => A): A = {
    seen += key
    val nested = json.value.get(key) match {
      case Some(o: JsObject)   => o
      case None | Some(JsNull) => Json.obj()
      case Some(_)             =>
        error(key, "expected an object")
        Json.obj()
    }
    val fields = new Fields(nested, at(key), errors)
    val result = f(fields)
    fields.done()
    result
  }

  /** an array of objects, each read field by field (`key[i].field` in the errors) */
  def objs[A](key: String)(f: Fields => A): Seq[A] = {
    seen += key
    json.value.get(key) match {
      case None | Some(JsNull)  => Seq.empty
      case Some(JsArray(items)) =>
        items.toSeq.zipWithIndex.flatMap {
          case (o: JsObject, i) =>
            val fields = new Fields(o, s"${at(key)}[$i]", errors)
            val result = f(fields)
            fields.done()
            Some(result)
          case (_, i)           =>
            errors += s"${at(key)}[$i]: expected an object"
            None
        }
      case Some(_)              =>
        error(key, "expected an array")
        Seq.empty
    }
  }

  def done(): Unit = json.keys.filterNot(seen.contains).toSeq.sorted.foreach(key => error(key, "unknown field"))
}

private[entities] object Fields {
  def isSecretRef(value: String): Boolean = value.contains("${vault://")

  def read[A](json: JsObject)(f: Fields => A): Either[Seq[String], A] = {
    val errors = mutable.ListBuffer.empty[String]
    val fields = new Fields(json, "", errors)
    val result = f(fields)
    fields.done()
    if (errors.isEmpty) Right(result) else Left(errors.toList)
  }
}

/**
 * TLS with certificates from the Otoroshi certificate store. `enabled` turns it on; without
 * certificates the JVM's default trust store is used.
 */
final case class TlsSettings(
    enabled: Boolean = false,
    clientCerts: Seq[String] = Seq.empty,
    trustedCerts: Seq[String] = Seq.empty,
    trustAll: Boolean = false,
    hostnameVerification: Boolean = true
) {
  def mtlsConfig: MtlsConfig = MtlsConfig(
    certs = clientCerts,
    trustedCerts = trustedCerts,
    mtls = enabled,
    loose = !hostnameVerification,
    trustAll = trustAll
  )
  def json: JsObject = Json.obj(
    "enabled"               -> enabled,
    "client_certs"          -> clientCerts,
    "trusted_certs"         -> trustedCerts,
    "trust_all"             -> trustAll,
    "hostname_verification" -> hostnameVerification
  )
}

object TlsSettings {
  /** the common fields, for the tls objects that add their own */
  def readFields(f: Fields): TlsSettings = TlsSettings(
    enabled = f.get[Boolean]("enabled", false),
    clientCerts = f.get[Seq[String]]("client_certs", Seq.empty),
    trustedCerts = f.get[Seq[String]]("trusted_certs", Seq.empty),
    trustAll = f.get[Boolean]("trust_all", false),
    hostnameVerification = f.get[Boolean]("hostname_verification", true)
  )
}

/** the settings of a connection, one kind of them per kind of broker */
sealed trait BrokerSettings {
  def kind: EventBrokerConnectionKind
  def json: JsObject
}

object BrokerSettings {

  def read(kind: EventBrokerConnectionKind, json: JsObject): Either[Seq[String], BrokerSettings] = kind match {
    case EventBrokerConnectionKind.Kafka    => KafkaSettings.read(json)
    case EventBrokerConnectionKind.RabbitMQ => RabbitMQSettings.read(json)
    case EventBrokerConnectionKind.Pulsar   => PulsarSettings.read(json)
    case EventBrokerConnectionKind.Redis    => RedisSettings.read(json)
    case EventBrokerConnectionKind.MQTT     => MqttSettings.read(json)
    case EventBrokerConnectionKind.Artemis  => ArtemisSettings.read(json)
  }

  /** a starting point for a new connection: what the backoffice form shows first */
  def template(kind: EventBrokerConnectionKind): BrokerSettings = kind match {
    case EventBrokerConnectionKind.Kafka    => KafkaSettings(bootstrapServers = Seq("localhost:9092"), defaultTopic = Some("events"))
    case EventBrokerConnectionKind.RabbitMQ => RabbitMQSettings(addresses = Seq("localhost:5672"), defaultQueue = Some("events"))
    case EventBrokerConnectionKind.Pulsar   => PulsarSettings(serviceUrl = "pulsar://localhost:6650", defaultTopic = Some("events"))
    case EventBrokerConnectionKind.Redis    => RedisSettings(uri = "redis://localhost:6379", defaultChannel = Some("events"))
    case EventBrokerConnectionKind.MQTT     => MqttSettings(host = "localhost", defaultTopic = Some("events"))
    case EventBrokerConnectionKind.Artemis  => ArtemisSettings(url = "tcp://localhost:61616", defaultAddress = Some("events"))
  }
}

// -------------------------------------------------------------------------------------------------
// kafka
// -------------------------------------------------------------------------------------------------

final case class KafkaSasl(
    mechanism: String = "PLAIN",
    username: Option[String] = None,
    password: Option[String] = None,
    jaasConfig: Option[String] = None
) {
  def json: JsObject = Json.obj("mechanism" -> mechanism, "username" -> username, "password" -> password, "jaas_config" -> jaasConfig)
}

/** tls with certificates from the store, or with keystore and truststore files */
final case class KafkaTls(
    tls: TlsSettings = TlsSettings(),
    keystorePath: Option[String] = None,
    truststorePath: Option[String] = None,
    storePassword: Option[String] = None
) {
  def json: JsObject = tls.json ++ Json.obj(
    "keystore_path"   -> keystorePath,
    "truststore_path" -> truststorePath,
    "store_password"  -> storePassword
  )
}

/** how the producer sends: what is not set keeps the default of the kafka client */
final case class KafkaProducer(
    /** all (every in-sync replica), 1 (the leader), 0 (nobody) */
    acks: Option[String] = None,
    idempotence: Option[Boolean] = None,
    /** none, gzip, snappy, lz4, zstd */
    compression: Option[String] = None,
    lingerMs: Option[Long] = None,
    batchSize: Option[Int] = None,
    maxInFlight: Option[Int] = None,
    deliveryTimeoutMs: Option[Long] = None
) {
  def properties: Map[String, String] = Seq(
    acks.map("acks" -> _),
    idempotence.map(i => "enable.idempotence" -> i.toString),
    compression.map("compression.type" -> _),
    lingerMs.map(l => "linger.ms" -> l.toString),
    batchSize.map(b => "batch.size" -> b.toString),
    maxInFlight.map(m => "max.in.flight.requests.per.connection" -> m.toString),
    deliveryTimeoutMs.map(d => "delivery.timeout.ms" -> d.toString)
  ).flatten.toMap

  def json: JsObject = Json.obj(
    "acks"                -> acks,
    "idempotence"         -> idempotence,
    "compression"         -> compression,
    "linger_ms"           -> lingerMs,
    "batch_size"          -> batchSize,
    "max_in_flight"       -> maxInFlight,
    "delivery_timeout_ms" -> deliveryTimeoutMs
  )
}

object KafkaProducer {
  def read(p: Fields): KafkaProducer = {
    val acks        = p.optString("acks")
    acks.foreach(a => p.check("acks", Seq("all", "-1", "1", "0").contains(a), "must be all, 1 or 0"))
    val idempotence = p.opt[Boolean]("idempotence")
    val inFlight    = p.opt[Int]("max_in_flight")
    if (idempotence.contains(true) && acks.exists(a => a != "all" && a != "-1")) p.error("idempotence", "needs acks all")
    if (idempotence.contains(true) && inFlight.exists(_ > 5)) p.error("idempotence", "needs max_in_flight 5 at most")
    val compression = p.optString("compression")
    compression.foreach(c => p.check("compression", Seq("none", "gzip", "snappy", "lz4", "zstd").contains(c), "must be one of none, gzip, snappy, lz4, zstd"))
    KafkaProducer(
      acks = acks,
      idempotence = idempotence,
      compression = compression,
      lingerMs = p.opt[Long]("linger_ms"),
      batchSize = p.opt[Int]("batch_size"),
      maxInFlight = inFlight,
      deliveryTimeoutMs = p.opt[Long]("delivery_timeout_ms")
    )
  }
}

final case class KafkaSettings(
    bootstrapServers: Seq[String],
    defaultTopic: Option[String] = None,
    securityProtocol: String = "PLAINTEXT",
    sasl: KafkaSasl = KafkaSasl(),
    tls: KafkaTls = KafkaTls(),
    producer: KafkaProducer = KafkaProducer(),
    /** raw kafka client properties, applied last: the ones KafkaProperties knows */
    properties: Map[String, String] = Map.empty
) extends BrokerSettings {

  def kind: EventBrokerConnectionKind = EventBrokerConnectionKind.Kafka

  def usesSasl: Boolean = securityProtocol.startsWith("SASL_")

  /** what otoroshi's own kafka support reads: its properties builder handles every tls and sasl case */
  def kafkaConfig: KafkaConfig = KafkaConfig(
    servers = bootstrapServers,
    keyPass = tls.storePassword,
    keystore = tls.keystorePath,
    truststore = tls.truststorePath,
    sendEvents = false,
    hostValidation = tls.tls.hostnameVerification,
    topic = defaultTopic.getOrElse(""),
    mtlsConfig = tls.tls.mtlsConfig,
    securityProtocol = securityProtocol,
    saslConfig =
      if (usesSasl) Some(SaslConfig(sasl.username.getOrElse(""), sasl.password.getOrElse(""), sasl.mechanism, sasl.jaasConfig))
      else None,
    properties = Some(properties).filter(_.nonEmpty)
  )

  def json: JsObject = Json.obj(
    "bootstrap_servers" -> bootstrapServers,
    "default_topic"     -> defaultTopic,
    "security_protocol" -> securityProtocol,
    "sasl"              -> sasl.json,
    "tls"               -> tls.json,
    "producer"          -> producer.json,
    "properties"        -> properties
  )
}

object KafkaSettings {

  val securityProtocols: Seq[String] = Seq("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL")
  val saslMechanisms: Seq[String]    = Seq("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512", "OAUTHBEARER", "GSSAPI")

  def read(json: JsObject): Either[Seq[String], KafkaSettings] = Fields.read(json) { f =>
    val servers  = f.required[Seq[String]]("bootstrap_servers").getOrElse(Seq.empty)
    if (f.opt[JsValue]("bootstrap_servers").isDefined && servers.isEmpty) f.error("bootstrap_servers", "must not be empty")
    servers.filterNot(s => s.contains("${vault://") || s.matches("^[^\\s:/]+:\\d+$")).foreach { s =>
      f.error("bootstrap_servers", s"'$s' is not a host:port")
    }
    val protocol = f.oneOf("security_protocol", "PLAINTEXT", securityProtocols)
    val sasl     = f.obj("sasl") { s =>
      KafkaSasl(
        mechanism = s.oneOf("mechanism", "PLAIN", saslMechanisms),
        username = s.optString("username"),
        password = s.optString("password"),
        jaasConfig = s.optString("jaas_config")
      )
    }
    // what a vault holds is checked again as the client is built
    sasl.jaasConfig.filterNot(Fields.isSecretRef).flatMap(KafkaProperties.refusedJaas).foreach(f.error("sasl.jaas_config", _))
    if (protocol.startsWith("SASL_") && sasl.jaasConfig.isEmpty && (sasl.username.isEmpty || sasl.password.isEmpty)) {
      f.error("sasl", s"$protocol needs a username and a password, or a jaas_config")
    }
    val tls      = f.obj("tls") { t =>
      KafkaTls(
        tls = TlsSettings.readFields(t),
        keystorePath = t.optString("keystore_path"),
        truststorePath = t.optString("truststore_path"),
        storePassword = t.optString("store_password")
      )
    }
    if ((tls.tls.enabled || tls.keystorePath.isDefined || tls.truststorePath.isDefined) && !protocol.endsWith("SSL")) {
      f.error("tls", s"tls needs security_protocol SSL or SASL_SSL, not $protocol")
    }
    if (tls.keystorePath.isDefined != tls.truststorePath.isDefined || (tls.keystorePath.isDefined && tls.storePassword.isEmpty)) {
      f.error("tls", "keystore_path, truststore_path and store_password go together")
    }
    if (tls.tls.trustAll) f.error("tls.trust_all", "kafka cannot trust every certificate: give the certificate of its ca in trusted_certs")
    if (tls.keystorePath.isDefined && (tls.tls.clientCerts.nonEmpty || tls.tls.trustedCerts.nonEmpty)) {
      f.error("tls", "the certificates come from the store (client_certs, trusted_certs) or from files (keystore_path, truststore_path), not both")
    }
    val properties = f.get[Map[String, String]]("properties", Map.empty)
    properties.toSeq.sortBy(_._1).foreach { (name, value) =>
      val refused = if (Fields.isSecretRef(value)) KafkaProperties.refusedName(name) else KafkaProperties.refused(name, value)
      refused.foreach(f.error(s"properties.$name", _))
    }
    KafkaSettings(
      bootstrapServers = servers,
      defaultTopic = f.optString("default_topic"),
      securityProtocol = protocol,
      sasl = sasl,
      tls = tls,
      producer = f.obj("producer")(KafkaProducer.read),
      properties = properties
    )
  }
}

// -------------------------------------------------------------------------------------------------
// rabbitmq
// -------------------------------------------------------------------------------------------------

final case class RabbitMQExchange(name: String, `type`: String = "topic", durable: Boolean = true, autoDelete: Boolean = false, arguments: JsObject = Json.obj()) {
  def json: JsObject = Json.obj("name" -> name, "type" -> `type`, "durable" -> durable, "auto_delete" -> autoDelete, "arguments" -> arguments)
}

/** `type`: classic, quorum, or stream (an append-only log, which replays) */
final case class RabbitMQQueue(name: String, `type`: String = "classic", durable: Boolean = true, autoDelete: Boolean = false, arguments: JsObject = Json.obj()) {
  def isStream: Boolean = `type` == "stream"
  def json: JsObject    = Json.obj("name" -> name, "type" -> `type`, "durable" -> durable, "auto_delete" -> autoDelete, "arguments" -> arguments)
}

final case class RabbitMQBinding(exchange: String, queue: String, routingKey: String = "", arguments: JsObject = Json.obj()) {
  def json: JsObject = Json.obj("exchange" -> exchange, "queue" -> queue, "routing_key" -> routingKey, "arguments" -> arguments)
}

/** what the client declares when it starts: declaring what exists already, the same way, does nothing */
final case class RabbitMQTopology(exchanges: Seq[RabbitMQExchange] = Seq.empty, queues: Seq[RabbitMQQueue] = Seq.empty, bindings: Seq[RabbitMQBinding] = Seq.empty) {
  def isEmpty: Boolean = exchanges.isEmpty && queues.isEmpty && bindings.isEmpty
  def json: JsObject   = Json.obj("exchanges" -> exchanges.map(_.json), "queues" -> queues.map(_.json), "bindings" -> bindings.map(_.json))
}

object RabbitMQTopology {
  def read(f: Fields): RabbitMQTopology = RabbitMQTopology(
    exchanges = f.objs("exchanges") { e =>
      val tpe = e.get[String]("type", "topic")
      e.check("type", tpe.nonEmpty, "must not be empty")
      RabbitMQExchange(e.requiredString("name").getOrElse(""), tpe, e.get[Boolean]("durable", true), e.get[Boolean]("auto_delete", false), e.get[JsObject]("arguments", Json.obj()))
    },
    queues = f.objs("queues") { q =>
      val tpe        = q.oneOf("type", "classic", Seq("classic", "quorum", "stream"))
      val durable    = q.get[Boolean]("durable", true)
      val autoDelete = q.get[Boolean]("auto_delete", false)
      if (tpe != "classic" && (!durable || autoDelete)) q.error("type", s"a $tpe queue is durable and not auto deleted")
      RabbitMQQueue(q.requiredString("name").getOrElse(""), tpe, durable, autoDelete, q.get[JsObject]("arguments", Json.obj()))
    },
    bindings = f.objs("bindings") { b =>
      RabbitMQBinding(b.requiredString("exchange").getOrElse(""), b.requiredString("queue").getOrElse(""), b.get[String]("routing_key", ""), b.get[JsObject]("arguments", Json.obj()))
    }
  )
}

final case class RabbitMQSettings(
    addresses: Seq[String],
    virtualHost: String = "/",
    username: Option[String] = None,
    password: Option[String] = None,
    defaultQueue: Option[String] = None,
    /** an address without a port gets 5671 with tls, 5672 without */
    tls: TlsSettings = TlsSettings(),
    topology: RabbitMQTopology = RabbitMQTopology()
) extends BrokerSettings {

  def kind: EventBrokerConnectionKind = EventBrokerConnectionKind.RabbitMQ

  /** the queues the topology declares as streams */
  def streams: Set[String] = topology.queues.filter(_.isStream).map(_.name).toSet

  def json: JsObject = Json.obj(
    "addresses"     -> addresses,
    "virtual_host"  -> virtualHost,
    "username"      -> username,
    "password"      -> password,
    "default_queue" -> defaultQueue,
    "tls"           -> tls.json,
    "topology"      -> topology.json
  )
}

object RabbitMQSettings {
  def read(json: JsObject): Either[Seq[String], RabbitMQSettings] = Fields.read(json) { f =>
    val addresses = f.required[Seq[String]]("addresses").getOrElse(Seq.empty)
    if (f.opt[JsValue]("addresses").isDefined && addresses.isEmpty) f.error("addresses", "must not be empty")
    addresses.filterNot(a => a.contains("${vault://") || a.matches("^[^\\s:/]+(:\\d+)?$")).foreach { a =>
      f.error("addresses", s"'$a' is not a host or a host:port")
    }
    RabbitMQSettings(
      addresses = addresses,
      virtualHost = f.get[String]("virtual_host", "/"),
      username = f.optString("username"),
      password = f.optString("password"),
      defaultQueue = f.optString("default_queue"),
      tls = f.obj("tls")(TlsSettings.readFields),
      topology = f.obj("topology")(RabbitMQTopology.read)
    )
  }
}

// -------------------------------------------------------------------------------------------------
// pulsar
// -------------------------------------------------------------------------------------------------

enum PulsarAuth {
  case Disabled
  case Token(token: String)
  case Basic(username: String, password: String)

  def json: JsObject = this match {
    case Disabled                  => Json.obj("kind" -> "none")
    case Token(token)              => Json.obj("kind" -> "token", "token" -> token)
    case Basic(username, password) => Json.obj("kind" -> "basic", "username" -> username, "password" -> password)
  }
}

final case class PulsarSettings(
    serviceUrl: String,
    tenant: String = "public",
    namespace: String = "default",
    defaultTopic: Option[String] = None,
    auth: PulsarAuth = PulsarAuth.Disabled,
    tls: TlsSettings = TlsSettings(),
    /** a pem file of trusted certificates, on top of `tls.trusted_certs` */
    tlsTrustCertsFilePath: Option[String] = None
) extends BrokerSettings {

  def kind: EventBrokerConnectionKind = EventBrokerConnectionKind.Pulsar

  def fullTopic(topic: String): String =
    if (topic.contains("://")) topic else s"persistent://$tenant/$namespace/$topic"

  /** what otoroshi's own pulsar support reads */
  def pulsarConfig: PulsarConfig = PulsarConfig(
    uri = serviceUrl,
    tlsTrustCertsFilePath = tlsTrustCertsFilePath,
    tenant = tenant,
    namespace = namespace,
    topic = defaultTopic.getOrElse(""),
    token = None,
    username = None,
    password = None,
    mtlsConfig = tls.mtlsConfig
  )

  def json: JsObject = Json.obj(
    "service_url"              -> serviceUrl,
    "tenant"                   -> tenant,
    "namespace"                -> namespace,
    "default_topic"            -> defaultTopic,
    "auth"                     -> auth.json,
    "tls"                      -> (tls.json ++ Json.obj("trust_certs_file_path" -> tlsTrustCertsFilePath))
  )
}

object PulsarSettings {
  def read(json: JsObject): Either[Seq[String], PulsarSettings] = Fields.read(json) { f =>
    val url              = f.requiredString("service_url").getOrElse("")
    f.check("service_url", url.isEmpty || url.startsWith("pulsar://") || url.startsWith("pulsar+ssl://"), "must start with pulsar:// or pulsar+ssl://")
    val auth             = f.obj("auth") { a =>
      // the form keeps the fields of the other kinds around
      a.allow("token", "username", "password")
      a.oneOf("kind", "none", Seq("none", "token", "basic")) match {
        case "token" => PulsarAuth.Token(a.requiredString("token").getOrElse(""))
        case "basic" => PulsarAuth.Basic(a.requiredString("username").getOrElse(""), a.requiredString("password").getOrElse(""))
        case _       => PulsarAuth.Disabled
      }
    }
    val (tls, trustCertsFile) = f.obj("tls")(t => (TlsSettings.readFields(t), t.optString("trust_certs_file_path")))
    if (tls.enabled && url.startsWith("pulsar://")) f.error("tls", "tls needs a pulsar+ssl:// service_url")
    PulsarSettings(
      serviceUrl = url,
      tenant = f.get[String]("tenant", "public"),
      namespace = f.get[String]("namespace", "default"),
      defaultTopic = f.optString("default_topic"),
      auth = auth,
      tls = tls,
      tlsTrustCertsFilePath = trustCertsFile
    )
  }
}

// -------------------------------------------------------------------------------------------------
// redis
// -------------------------------------------------------------------------------------------------

/** what only a connection in `streams` mode uses */
final case class RedisStreamsSettings(
    defaultStream: Option[String] = None,
    /** trims the stream on each XADD, to about that many entries (exactly, with `exact_trimming`). none: no limit */
    maxLength: Option[Long] = None,
    exactTrimming: Boolean = false,
    /** the field of an entry holding the data: the other fields are its headers */
    dataField: String = "data",
    /** an entry left unacked that long by a consumer of a group goes to another one. 0: never */
    claimMinIdleMs: Long = 60000L
) {
  def json: JsObject = Json.obj(
    "default_stream"    -> defaultStream,
    "max_length"        -> maxLength,
    "exact_trimming"    -> exactTrimming,
    "data_field"        -> dataField,
    "claim_min_idle_ms" -> claimMinIdleMs
  )
}

final case class RedisSettings(
    /** redis://, or rediss:// for tls */
    uri: String,
    username: Option[String] = None,
    password: Option[String] = None,
    /** pubsub (channels, fire and forget) or streams (an append-only log, with groups and acks) */
    mode: String = "pubsub",
    defaultChannel: Option[String] = None,
    streams: RedisStreamsSettings = RedisStreamsSettings(),
    /** on with `enabled`, or with a `rediss://` uri */
    tls: TlsSettings = TlsSettings(),
    startTls: Boolean = false,
    ioThreadPoolSize: Option[Int] = None,
    computationThreadPoolSize: Option[Int] = None
) extends BrokerSettings {

  def kind: EventBrokerConnectionKind = EventBrokerConnectionKind.Redis

  def isStreams: Boolean = mode == "streams"

  def usesTls: Boolean = tls.enabled || uri.trim.toLowerCase.startsWith("rediss:")

  def json: JsObject = Json.obj(
    "uri"                          -> uri,
    "username"                     -> username,
    "password"                     -> password,
    "mode"                         -> mode,
    "default_channel"              -> defaultChannel,
    "streams"                      -> streams.json,
    "tls"                          -> (tls.json ++ Json.obj("start_tls" -> startTls)),
    "io_thread_pool_size"          -> ioThreadPoolSize,
    "computation_thread_pool_size" -> computationThreadPoolSize
  )
}

object RedisSettings {
  def read(json: JsObject): Either[Seq[String], RedisSettings] = Fields.read(json) { f =>
    val uri                = f.requiredString("uri").getOrElse("")
    f.check("uri", uri.isEmpty || Try(RedisURI.create(uri)).isSuccess, "is not a redis uri")
    val (tls, startTls)    = f.obj("tls")(t => (TlsSettings.readFields(t), t.get[Boolean]("start_tls", false)))
    val streams            = f.obj("streams") { s =>
      // 0: no limit, what an emptied form field sends
      val maxLength = s.opt[Long]("max_length")
      if (maxLength.exists(_ < 0)) s.error("max_length", "must not be negative")
      val claim     = s.get[Long]("claim_min_idle_ms", 60000L)
      if (claim < 0) s.error("claim_min_idle_ms", "must not be negative")
      val field     = s.get[String]("data_field", "data")
      if (field.isEmpty) s.error("data_field", "must not be empty")
      RedisStreamsSettings(
        defaultStream = s.optString("default_stream"),
        maxLength = maxLength.filter(_ > 0),
        exactTrimming = s.get[Boolean]("exact_trimming", false),
        dataField = field,
        claimMinIdleMs = claim
      )
    }
    RedisSettings(
      uri = uri,
      username = f.optString("username"),
      password = f.optString("password"),
      mode = f.oneOf("mode", "pubsub", Seq("pubsub", "streams")),
      defaultChannel = f.optString("default_channel"),
      streams = streams,
      tls = tls,
      startTls = startTls,
      ioThreadPoolSize = f.opt[Int]("io_thread_pool_size"),
      computationThreadPoolSize = f.opt[Int]("computation_thread_pool_size")
    )
  }
}

// -------------------------------------------------------------------------------------------------
// mqtt
// -------------------------------------------------------------------------------------------------

final case class MqttSettings(
    host: String,
    port: Int = 1883,
    /** 5, or 3 for mqtt 3.1.1 */
    version: Int = 5,
    /** tcp, or websocket */
    transport: String = "tcp",
    websocketPath: String = "/mqtt",
    tls: TlsSettings = TlsSettings(),
    /** each client gets this prefix and a random suffix: every node needs a client id of its own */
    clientIdPrefix: String = "otoroshi",
    username: Option[String] = None,
    password: Option[String] = None,
    defaultTopic: Option[String] = None,
    defaultQos: Int = 0,
    retain: Boolean = false,
    cleanSession: Boolean = true,
    /** mqtt 5: how long the broker keeps the session once disconnected */
    sessionExpirySeconds: Long = 0L,
    connectionTimeoutSeconds: Int = 10,
    keepAliveSeconds: Int = 60
) extends BrokerSettings {

  def kind: EventBrokerConnectionKind = EventBrokerConnectionKind.MQTT

  def isV5: Boolean = version == 5

  def json: JsObject = Json.obj(
    "host"                       -> host,
    "port"                       -> port,
    "version"                    -> version,
    "transport"                  -> transport,
    "websocket_path"             -> websocketPath,
    "tls"                        -> tls.json,
    "client_id_prefix"           -> clientIdPrefix,
    "username"                   -> username,
    "password"                   -> password,
    "default_topic"              -> defaultTopic,
    "default_qos"                -> defaultQos,
    "retain"                     -> retain,
    "clean_session"              -> cleanSession,
    "session_expiry_seconds"     -> sessionExpirySeconds,
    "connection_timeout_seconds" -> connectionTimeoutSeconds,
    "keep_alive_seconds"         -> keepAliveSeconds
  )
}

object MqttSettings {
  def read(json: JsObject): Either[Seq[String], MqttSettings] = Fields.read(json) { f =>
    val prefix  = f.get[String]("client_id_prefix", "otoroshi")
    // mqtt 3.1.1 servers only have to accept 23 characters: the random suffix takes 9
    f.check("client_id_prefix", prefix.length <= 14 && prefix.matches("^[0-9a-zA-Z-]*$"), "at most 14 letters, digits or dashes")
    val version = f.get[Int]("version", 5)
    if (version != 3 && version != 5) f.error("version", "must be 3 (mqtt 3.1.1) or 5")
    val expiry  = f.get[Long]("session_expiry_seconds", 0L)
    if (expiry < 0 || expiry > 4294967295L) f.error("session_expiry_seconds", "must be between 0 and 4294967295")
    if (expiry > 0 && version != 5) f.error("session_expiry_seconds", "is an mqtt 5 setting")
    val path    = f.get[String]("websocket_path", "/mqtt")
    f.check("websocket_path", path.startsWith("/"), "must start with /")
    MqttSettings(
      host = f.requiredString("host").getOrElse(""),
      port = f.intIn("port", 1883, 1, 65535),
      version = version,
      transport = f.oneOf("transport", "tcp", Seq("tcp", "websocket")),
      websocketPath = path,
      tls = f.obj("tls")(TlsSettings.readFields),
      clientIdPrefix = prefix,
      username = f.optString("username"),
      password = f.optString("password"),
      defaultTopic = f.optString("default_topic"),
      defaultQos = f.intIn("default_qos", 0, 0, 2),
      retain = f.get[Boolean]("retain", false),
      cleanSession = f.get[Boolean]("clean_session", true),
      sessionExpirySeconds = expiry,
      connectionTimeoutSeconds = f.intIn("connection_timeout_seconds", 10, 1, 300),
      keepAliveSeconds = f.intIn("keep_alive_seconds", 60, 0, 65535)
    )
  }
}

// -------------------------------------------------------------------------------------------------
// artemis
// -------------------------------------------------------------------------------------------------

final case class ArtemisSettings(
    /** a core url: `tcp://host:61616`, `(tcp://a:61616,tcp://b:61616)?ha=true`, with its netty parameters (`sslEnabled=true`, ...) */
    url: String,
    username: Option[String] = None,
    password: Option[String] = None,
    defaultAddress: Option[String] = None,
    /** what an address is when the call does not say: multicast (every subscription gets every message) or anycast (a queue) */
    defaultRoutingType: String = "multicast",
    /** messages written to disk by the broker, kept across a restart */
    durable: Boolean = true,
    /** the event's source and id as duplicate id (`_AMQ_DUPL_ID`): the broker drops an event published twice */
    duplicateDetection: Boolean = false,
    /** what a consumer may buffer ahead, in bytes: 0 none, -1 no limit */
    consumerWindowSize: Int = 1024 * 1024,
    /** how many times the client reconnects on its own after losing the broker: -1 forever, 0 never */
    reconnectAttempts: Int = -1,
    /** how long a call to the broker (a send, a query) may wait for its answer */
    callTimeoutMs: Long = 10000L,
    tls: TlsSettings = TlsSettings()
) extends BrokerSettings {

  def kind: EventBrokerConnectionKind = EventBrokerConnectionKind.Artemis

  def json: JsObject = Json.obj(
    "url"                  -> url,
    "username"             -> username,
    "password"             -> password,
    "default_address"      -> defaultAddress,
    "default_routing_type" -> defaultRoutingType,
    "durable"              -> durable,
    "duplicate_detection"  -> duplicateDetection,
    "consumer_window_size" -> consumerWindowSize,
    "reconnect_attempts"   -> reconnectAttempts,
    "call_timeout_ms"      -> callTimeoutMs,
    "tls"                  -> tls.json
  )
}

object ArtemisSettings {
  def read(json: JsObject): Either[Seq[String], ArtemisSettings] = Fields.read(json) { f =>
    val url     = f.requiredString("url").getOrElse("")
    // builds nothing that connects: the locator only parses the url
    f.check("url", url.isEmpty || Try(ActiveMQClient.createServerLocator(url).close()).isSuccess, "is not an artemis core url (tcp://host:61616)")
    val window  = f.get[Int]("consumer_window_size", 1024 * 1024)
    if (window < -1) f.error("consumer_window_size", "must be -1 (no limit), 0 (no buffer) or more")
    val retries = f.get[Int]("reconnect_attempts", -1)
    if (retries < -1) f.error("reconnect_attempts", "must be -1 (forever), 0 (never) or more")
    val timeout = f.get[Long]("call_timeout_ms", 10000L)
    if (timeout < 100) f.error("call_timeout_ms", "must be at least 100")
    ArtemisSettings(
      url = url,
      username = f.optString("username"),
      password = f.optString("password"),
      defaultAddress = f.optString("default_address"),
      defaultRoutingType = f.oneOf("default_routing_type", "multicast", Seq("multicast", "anycast")),
      durable = f.get[Boolean]("durable", true),
      duplicateDetection = f.get[Boolean]("duplicate_detection", false),
      consumerWindowSize = window,
      reconnectAttempts = retries,
      callTimeoutMs = timeout,
      tls = f.obj("tls")(TlsSettings.readFields)
    )
  }
}
