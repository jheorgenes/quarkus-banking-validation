package br.com.alura;

import io.quarkus.logging.Log;
import jakarta.enterprise.context.ApplicationScoped;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.eclipse.microprofile.config.Config;

import java.util.Properties;

@ApplicationScoped
public class KafkaConfiguration {

    /* Injetando a configuração do kafka */
    private final KafkaProducer<String, String> producer;

    public KafkaConfiguration(Config config) {
        // Pegando o host do kafka definido no application.properties
        String kafkaHost = config.getValue("producer.kafka.host", String.class);

        // Configurando as properties do kafka
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaHost); //Definindo o host
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        this.producer = new KafkaProducer<>(props); //Inicializando o producer com as properties
    }

    public void enviarMensagem(String topico, String mensagem) {
        // ProducerRecord é o objeto que vai ser enviado para o kafka (que o kafka consegue interpretar)
        ProducerRecord<String, String> record = new ProducerRecord<>(topico, mensagem);
        // Enviando a mensagem para o kafka com o offset (posição) da mensagem
        producer.send(record, (metadata, exception) -> {
            if(exception == null) {
                Log.info("Mensagem enviada: " + metadata.offset());
            } else {
                exception.getStackTrace();
            }
        });
    }
}
