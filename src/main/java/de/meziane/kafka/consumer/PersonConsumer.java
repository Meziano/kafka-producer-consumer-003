package de.meziane.kafka.consumer;

import de.meziane.kafka.model.Person;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class PersonConsumer {
    @KafkaListener(topics = "persons", groupId = "persons-group")
    public void listen(ConsumerRecord<String, Person> record) {
        Person person = record.value();
        log.info("key-'{}': {} lives in '{}' and is {} years old. ", record.key(), person.getName(), person.getAddress(), person.getAge());
    }
}
