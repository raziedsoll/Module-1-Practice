package org.aldorion.module4practice;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@Profile("cdc")
public final class CdcConsumer {

    @KafkaListener(topics = {"${cdc.topics.users}", "${cdc.topics.orders}"})
    public void logChange(ConsumerRecord<String, String> record) {
        log.info("topic={} partition={} offset={} key={} value={}",
                record.topic(), record.partition(), record.offset(), record.key(), record.value());
    }
}
