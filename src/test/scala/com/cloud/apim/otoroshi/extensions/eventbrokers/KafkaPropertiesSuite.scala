package com.cloud.apim.otoroshi.extensions.eventbrokers

import com.cloud.apim.otoroshi.extensions.eventbrokers.clients.KafkaBrokerClient
import com.cloud.apim.otoroshi.extensions.eventbrokers.entities.*
import org.apache.kafka.common.config.types.Password
import org.apache.kafka.common.security.JaasContext
import play.api.Configuration

import scala.jdk.CollectionConverters.*

/** the client properties of the security settings of a kafka connection */
class KafkaPropertiesSuite extends munit.FunSuite {

  val base  = KafkaSettings(bootstrapServers = Seq("k:9092"))
  val oauth = "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required clientId=\"id\" clientSecret=\"s3cr3t\";"

  test("plaintext: the protocol, and nothing else") {
    assertEquals(KafkaBrokerClient.properties(base), Map("security.protocol" -> "PLAINTEXT"))
  }

  test("sasl: the login module of the mechanism, with the credentials quoted") {
    val scram = KafkaBrokerClient.properties(base.copy(securityProtocol = "SASL_PLAINTEXT", sasl = KafkaSasl("SCRAM-SHA-512", Some("alice"), Some("p\"a\\ss"))))
    assertEquals(scram("sasl.mechanism"), "SCRAM-SHA-512")
    assertEquals(scram("sasl.jaas.config"), """org.apache.kafka.common.security.scram.ScramLoginModule required username="alice" password="p\"a\\ss";""")
    val plain = KafkaBrokerClient.properties(base.copy(securityProtocol = "SASL_SSL", sasl = KafkaSasl("PLAIN", Some("bob"), Some("x"))))
    assert(plain("sasl.jaas.config").startsWith("org.apache.kafka.common.security.plain.PlainLoginModule required"), plain.toString)
    val jaas  = KafkaBrokerClient.properties(base.copy(securityProtocol = "SASL_SSL", sasl = KafkaSasl("OAUTHBEARER", jaasConfig = Some(oauth))))
    assertEquals(jaas("sasl.jaas.config"), oauth)
  }

  test("sasl: the credentials are read back as they are, whatever they hold") {
    val username = "al\"ice\\"
    val password = "p\nother=\"x\"\r;"
    val props    = KafkaBrokerClient.properties(base.copy(securityProtocol = "SASL_SSL", sasl = KafkaSasl("PLAIN", Some(username), Some(password))))
    val entries  = JaasContext.loadClientContext(Map("sasl.jaas.config" -> new Password(props("sasl.jaas.config"))).asJava).configurationEntries().asScala
    assertEquals(entries.map(_.getOptions.asScala.toMap[String, Any]).toSeq, Seq(Map[String, Any]("username" -> username, "password" -> password)))
  }

  test("ssl with key stores in files, without hostname verification") {
    val props = KafkaBrokerClient.properties(
      base.copy(securityProtocol = "SSL", tls = KafkaTls(TlsSettings(hostnameVerification = false), Some("/k.jks"), Some("/t.jks"), Some("secret")))
    )
    assertEquals(props("ssl.keystore.location"), "/k.jks")
    assertEquals(props("ssl.truststore.password"), "secret")
    assertEquals(props("ssl.endpoint.identification.algorithm"), "")
    assert(!props.contains("sasl.mechanism"), props.toString)
  }

  test("what the settings of a stored connection hold is checked again") {
    def refused(settings: KafkaSettings) = intercept[InvalidConnectionSettings](KafkaBrokerClient.properties(settings)).errors
    assert(refused(base.copy(properties = Map("interceptor.classes" -> "com.acme.Interceptor", "acks" -> "all"))).exists(_.startsWith("properties.interceptor.classes: ")))
    // a vault that was not resolved is no exception here
    assert(refused(base.copy(properties = Map("partitioner.class" -> "${vault://a/b}"))).exists(_.startsWith("properties.partitioner.class: ")))
    assert(refused(base.copy(securityProtocol = "SASL_SSL", sasl = KafkaSasl("PLAIN", jaasConfig = Some("com.acme.LoginModule required;")))).exists(_.startsWith("sasl.jaas_config: ")))
  }

  test("the classes a property may name are the ones of the kafka client") {
    Seq(
      "partitioner.class"                 -> "org.apache.kafka.clients.producer.RoundRobinPartitioner",
      "partition.assignment.strategy"     -> "org.apache.kafka.clients.consumer.StickyAssignor",
      "sasl.login.callback.handler.class" -> "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler",
      "sasl.login.callback.handler.class" -> "org.apache.kafka.common.security.oauthbearer.secured.OAuthBearerLoginCallbackHandler"
    ).foreach { (name, value) =>
      assertEquals(KafkaProperties.refused(name, value), None)
      Class.forName(value)
    }
  }

  test("who runs the gateway may allow everything") {
    val before = KafkaProperties.unsafeAllowed
    KafkaProperties.configure(Configuration.from(Map(KafkaProperties.AllowUnsafeSetting -> true)))
    try {
      assertEquals(KafkaProperties.refused("interceptor.classes", "com.acme.Interceptor"), None)
      assertEquals(KafkaProperties.refusedJaas("com.sun.security.auth.module.Krb5LoginModule required useKeyTab=true keyTab=\"/etc/krb5.keytab\";"), None)
    } finally KafkaProperties.allowUnsafe(before)
  }

  test("the raw properties of the connection come last") {
    assertEquals(KafkaBrokerClient.properties(base.copy(properties = Map("security.protocol" -> "SSL")))("security.protocol"), "SSL")
  }
}
