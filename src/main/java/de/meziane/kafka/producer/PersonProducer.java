package de.meziane.kafka.producer;


import de.meziane.kafka.model.Person;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class PersonProducer {

    @Autowired
    private KafkaTemplate<String, Person> kafkaTemplate;

    public void sendMessage(String topic, String key, Person person) {
        ProducerRecord<String, Person> record =
                new ProducerRecord<>("persons", key, person);
//        kafkaTemplate.send(topic, person) ;
        kafkaTemplate.send(record);
    }
}
