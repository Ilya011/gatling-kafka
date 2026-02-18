package simulations

import io.gatling.javaapi.core.*
import io.gatling.javaapi.core.CoreDsl.*
import io.prometheus.client.Counter
import io.prometheus.client.Histogram
import io.prometheus.client.exporter.HTTPServer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.StringSerializer
import java.time.Duration
import java.util.*

object InnGenerator {
    fun generate(): String {
        val digits = (0..9).map { (0..9).random() }.toMutableList()
        val n11 = (7*digits[0] + 2*digits[1] + 4*digits[2] + 10*digits[3] +
                3*digits[4] + 5*digits[5] + 9*digits[6] + 4*digits[7] +
                6*digits[8] + 8*digits[9]) % 11 % 10
        val n12 = (3*digits[0] + 7*digits[1] + 2*digits[2] + 4*digits[3] +
                10*digits[4] + 3*digits[5] + 5*digits[6] + 9*digits[7] +
                4*digits[8] + 6*digits[9] + 8*n11) % 11 % 10
        return digits.joinToString("") + n11.toString() + n12.toString()
    }
}

object NameGenerator {
    private val maleLastNames = listOf("Zaкроев","Ivanov","Petrov","Sidorov","Kuznecov")
    private val femaleLastNames = listOf("Lazoreva","Ivanova","Petrova","Sidorova","Kuznecova")
    private val maleFirstNames = listOf("Vasiliy","Aleksandr","Dmitriy","Nikolay","Sergey")
    private val femaleFirstNames = listOf("Mariya","Anna","Elena","Olga","Natalya")
    private val malePatronymics = listOf("Gennadievich","Aleksandrovich","Dmitrievich","Nikolaevich","Sergeevich")
    private val femalePatronymics = listOf("Nikolaevna","Aleksandrovna","Dmitrievna","Gennadievna","Sergeevna")

    fun generate(): String {
        return if (Random().nextBoolean()) {
            maleLastNames.random() + " " + maleFirstNames.random() + " " + malePatronymics.random()
        } else {
            femaleLastNames.random() + " " + femaleFirstNames.random() + " " + femalePatronymics.random()
        }
    }
}

object KafkaProducerHolder {
    private val props = Properties().apply {
        put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
        put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
        put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
        put(ProducerConfig.ACKS_CONFIG, "1")
    }
    val producer = KafkaProducer<String, String>(props)

    fun send(topic: String, message: String) {
        producer.send(ProducerRecord(topic, UUID.randomUUID().toString(), message))
    }
}

object GatlingMetrics {
    val messagesTotal: Counter = Counter.build()
        .name("gatling_kafka_messages_total")
        .help("Total messages sent to Kafka")
        .register()

    val messageErrors: Counter = Counter.build()
        .name("gatling_kafka_errors_total")
        .help("Total errors sending to Kafka")
        .register()

    val sendDuration: Histogram = Histogram.build()
        .name("gatling_kafka_send_duration_seconds")
        .help("Kafka send duration in seconds")
        .buckets(0.001, 0.005, 0.01, 0.05, 0.1, 0.5)
        .register()

    val server: HTTPServer = HTTPServer(9091)

    init {
        println(">>> Prometheus metrics server started on port 9091")
    }
}

class KafkaSimulation : Simulation() {

    private val topic = "test-topic"

    private val sendToKafka = exec { session ->
        val msgId = UUID.randomUUID().toString()
        val fullName = NameGenerator.generate()
        val inn = InnGenerator.generate()
        val payload = """{"msg_id": "$msgId", "full_name": "$fullName", "inn": "$inn"}"""

        val timer = GatlingMetrics.sendDuration.startTimer()
        try {
            KafkaProducerHolder.send(topic, payload)
            GatlingMetrics.messagesTotal.inc()
        } catch (e: Exception) {
            GatlingMetrics.messageErrors.inc()
            System.err.println("Kafka error: ${e.message}")
        } finally {
            timer.observeDuration()
        }
        session
    }

    private val kafkaScenario = scenario("Kafka Load Test").exec(sendToKafka)

    init {
        GatlingMetrics // <-- инициализируем объект, поднимаем HTTP сервер
        setUp(
            kafkaScenario.injectOpen(
                constantUsersPerSec(10.0).during(Duration.ofMinutes(5)),
                constantUsersPerSec(15.0).during(Duration.ofMinutes(5)),
                constantUsersPerSec(25.0).during(Duration.ofMinutes(5)),
                constantUsersPerSec(50.0).during(Duration.ofMinutes(5))
            )
        )
    }
}
