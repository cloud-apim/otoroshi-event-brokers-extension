package com.cloud.apim.otoroshi.extensions.eventbrokers.entities

import org.apache.kafka.common.config.types.Password
import org.apache.kafka.common.security.JaasContext
import play.api.Configuration

import java.util.concurrent.atomic.AtomicBoolean
import scala.jdk.CollectionConverters.*
import scala.util.Try

/**
 * The raw kafka client properties and the jaas configuration a connection may have: what tunes its
 * client (sizes, delays, retries, tls versions...).
 *
 * What is not known here is refused, a new property of kafka included. `kafka.allow-unsafe-properties`,
 * in the configuration of the extension, lets everything through.
 */
object KafkaProperties {

  /** the setting of the extension, in the configuration file */
  val AllowUnsafeSetting = "kafka.allow-unsafe-properties"

  /** where kafka reads which configuration providers a client may name */
  private val AutomaticProviders = "org.apache.kafka.automatic.config.providers"

  private val unsafe = new AtomicBoolean(false)

  def unsafeAllowed: Boolean = unsafe.get()

  private[eventbrokers] def allowUnsafe(allowed: Boolean): Unit = unsafe.set(allowed)

  /** read once, as the extension starts, before any connection does */
  def configure(configuration: Configuration): Unit = {
    allowUnsafe(configuration.getOptional[Boolean](AllowUnsafeSetting).getOrElse(false))
    // for every kafka client of the jvm, unless who runs it decided otherwise
    if (!unsafeAllowed && System.getProperty(AutomaticProviders) == null) System.setProperty(AutomaticProviders, "none")
  }

  private val plain: Set[String] = Set(
    // the client
    "client.id",
    "client.rack",
    "client.dns.lookup",
    "connections.max.idle.ms",
    "default.api.timeout.ms",
    "metadata.max.age.ms",
    "metadata.max.idle.ms",
    "metadata.recovery.strategy",
    "receive.buffer.bytes",
    "reconnect.backoff.max.ms",
    "reconnect.backoff.ms",
    "request.timeout.ms",
    "retries",
    "retry.backoff.max.ms",
    "retry.backoff.ms",
    "send.buffer.bytes",
    "socket.connection.setup.timeout.max.ms",
    "socket.connection.setup.timeout.ms",
    "auto.include.jmx.reporter",
    "enable.metrics.push",
    "metrics.num.samples",
    "metrics.recording.level",
    "metrics.sample.window.ms",
    // the producer
    "acks",
    "batch.size",
    "buffer.memory",
    "compression.gzip.level",
    "compression.lz4.level",
    "compression.type",
    "compression.zstd.level",
    "delivery.timeout.ms",
    "enable.idempotence",
    "linger.ms",
    "max.block.ms",
    "max.in.flight.requests.per.connection",
    "max.request.size",
    "partitioner.adaptive.partitioning.enable",
    "partitioner.availability.timeout.ms",
    "partitioner.ignore.keys",
    // the consumer
    "allow.auto.create.topics",
    "auto.commit.interval.ms",
    "auto.offset.reset",
    "check.crcs",
    "enable.auto.commit",
    "exclude.internal.topics",
    "fetch.max.bytes",
    "fetch.max.wait.ms",
    "fetch.min.bytes",
    "group.id",
    "group.instance.id",
    "group.protocol",
    "group.remote.assignor",
    "heartbeat.interval.ms",
    "isolation.level",
    "max.partition.fetch.bytes",
    "max.poll.interval.ms",
    "max.poll.records",
    "session.timeout.ms",
    // sasl
    "security.protocol",
    "sasl.mechanism",
    "sasl.login.connect.timeout.ms",
    "sasl.login.read.timeout.ms",
    "sasl.login.refresh.buffer.seconds",
    "sasl.login.refresh.min.period.seconds",
    "sasl.login.refresh.window.factor",
    "sasl.login.refresh.window.jitter",
    "sasl.login.retry.backoff.max.ms",
    "sasl.login.retry.backoff.ms",
    "sasl.oauthbearer.scope.claim.name",
    "sasl.oauthbearer.sub.claim.name",
    // tls, with certificates given inline
    "ssl.cipher.suites",
    "ssl.enabled.protocols",
    "ssl.endpoint.identification.algorithm",
    "ssl.key.password",
    "ssl.keystore.certificate.chain",
    "ssl.keystore.key",
    "ssl.protocol",
    "ssl.truststore.certificates"
  )

  private def oneOf(values: String*)(value: String): Option[String] =
    if (values.contains(value.trim)) None else Some(s"must be one of ${values.mkString(", ")}")

  private def allOf(values: String*)(value: String): Option[String] =
    if (value.split(",").map(_.trim).filter(_.nonEmpty).forall(values.contains)) None else Some(s"must be made of ${values.mkString(", ")}")

  /** the ones whose value matters too: classes of the library itself, https */
  private val checked: Map[String, String => Option[String]] = Map(
    "partitioner.class"                     -> oneOf("org.apache.kafka.clients.producer.RoundRobinPartitioner"),
    "partition.assignment.strategy"         -> allOf(
      "org.apache.kafka.clients.consumer.RangeAssignor",
      "org.apache.kafka.clients.consumer.RoundRobinAssignor",
      "org.apache.kafka.clients.consumer.StickyAssignor",
      "org.apache.kafka.clients.consumer.CooperativeStickyAssignor"
    ),
    "sasl.login.callback.handler.class"     -> oneOf(
      "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler",
      "org.apache.kafka.common.security.oauthbearer.secured.OAuthBearerLoginCallbackHandler"
    ),
    "sasl.oauthbearer.token.endpoint.url"   -> (url => if (url.trim.toLowerCase.startsWith("https://")) None else Some("must be an https url")),
    "ssl.keystore.type"                     -> oneOf("JKS", "PKCS12", "PEM"),
    "ssl.truststore.type"                   -> oneOf("JKS", "PKCS12", "PEM")
  )

  /** what is wrong with the name of a property */
  def refusedName(name: String): Option[String] =
    if (unsafeAllowed || plain.contains(name) || checked.contains(name)) None
    else Some(s"not a property a connection may set (see $AllowUnsafeSetting)")

  /** what is wrong with a property */
  def refused(name: String, value: String): Option[String] =
    if (unsafeAllowed) None else refusedName(name).orElse(checked.get(name).flatMap(_.apply(value)))

  /** the login modules, with the options each may have */
  private val loginModules: Map[String, String => Boolean] = Map(
    "org.apache.kafka.common.security.plain.PlainLoginModule"             -> Set("username", "password"),
    "org.apache.kafka.common.security.scram.ScramLoginModule"             -> Set("username", "password", "tokenauth"),
    "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule" -> ((option: String) =>
      Set("clientId", "clientSecret", "scope").contains(option) || option.startsWith("extension_") || option.startsWith("unsecuredLogin")
    )
  )

  /** what is wrong with a jaas configuration, read as kafka reads it */
  def refusedJaas(jaas: String): Option[String] =
    if (unsafeAllowed) None
    else
      Try(JaasContext.loadClientContext(Map("sasl.jaas.config" -> new Password(jaas)).asJava).configurationEntries().asScala.toSeq).toOption match {
        case None          => Some("not a valid jaas configuration: <login module> required <option>=\"<value>\";")
        case Some(entries) =>
          entries.flatMap { entry =>
            loginModules.get(entry.getLoginModuleName) match {
              case None          =>
                Some(s"${entry.getLoginModuleName} is not a login module a connection may use: ${loginModules.keys.toSeq.sorted.mkString(", ")} (see $AllowUnsafeSetting)")
              case Some(allowed) =>
                entry.getOptions.keySet().asScala.toSeq.sorted.filterNot(allowed) match {
                  case Seq()   => None
                  case refused => Some(s"${refused.mkString(", ")}: not an option a connection may set (see $AllowUnsafeSetting)")
                }
            }
          }.headOption
      }
}
