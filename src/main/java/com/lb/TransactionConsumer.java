package com.lb;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;

/**
 * Hello world!
 *
 */
public class TransactionConsumer
{
    private static final Logger logger = LoggerFactory.getLogger(TransactionConsumer.class);

    public static void main( String[] args ) {
        Properties fileProps = new Properties();
        try (InputStream in = TransactionConsumer.class.getClassLoader().getResourceAsStream("application.properties")) {
            if (in != null) {
                fileProps.load(in);
            }
        } catch (IOException e) {
            logger.warn("Could not load application.properties: {}", e.getMessage());
        }

        // helper to resolve config: System property -> ENV -> properties file -> default
        ConfigResolver cfg = new ConfigResolver(fileProps);

        // Build Kafka client properties from the external properties file. Supported keys:
        // - kafka.consumer.<kafka-client-prop>=value  -> added to consumer props as <kafka-client-prop>
        // - kafka.producer.<kafka-client-prop>=value  -> added to producer props as <kafka-client-prop>
        // - kafka.<shared-prop>=value                 -> added to both consumer and producer (e.g. kafka.bootstrap.servers)
        Properties consumerProps = new Properties();
        Properties producerProps = new Properties();

        for (String name : fileProps.stringPropertyNames()) {
            if (name.startsWith("kafka.consumer.")) {
                String propKey = name.substring("kafka.consumer.".length());
                consumerProps.put(propKey, cfg.get(name, fileProps.getProperty(name)));
            } else if (name.startsWith("kafka.producer.")) {
                String propKey = name.substring("kafka.producer.".length());
                producerProps.put(propKey, cfg.get(name, fileProps.getProperty(name)));
            } else if (name.startsWith("kafka.")) {
                // topics and other non-client keys are handled separately; only add shared client props here
                if (name.startsWith("kafka.topic.")) {
                    // skip - not a client prop
                } else {
                    String propKey = name.substring("kafka.".length());
                    String val = cfg.get(name, fileProps.getProperty(name));
                    consumerProps.put(propKey, val);
                    producerProps.put(propKey, val);
                }
            }
        }

        // Ensure sensible defaults if not provided by file / env / system props
        consumerProps.putIfAbsent(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, cfg.get("kafka.bootstrap.servers", "localhost:9092"));
        consumerProps.putIfAbsent(ConsumerConfig.GROUP_ID_CONFIG, cfg.get("kafka.group.id", "txn-dedup-group"));
        consumerProps.putIfAbsent(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, cfg.get("kafka.consumer.key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer"));
        consumerProps.putIfAbsent(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, cfg.get("kafka.consumer.value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer"));
        consumerProps.putIfAbsent(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, cfg.get("kafka.consumer.auto.offset.reset", "earliest"));

        producerProps.putIfAbsent("bootstrap.servers", cfg.get("kafka.producer.bootstrap.servers", cfg.get("kafka.bootstrap.servers", "localhost:9092")));
        producerProps.putIfAbsent("key.serializer", cfg.get("kafka.producer.key.serializer", "org.apache.kafka.common.serialization.StringSerializer"));
        producerProps.putIfAbsent("value.serializer", cfg.get("kafka.producer.value.serializer", "org.apache.kafka.common.serialization.StringSerializer"));

        Set<String> seenTransactionIds = new HashSet<>();

        String inputTopic = cfg.get("kafka.topic.input", "transactions");
        String duplicateTopic = cfg.get("kafka.topic.duplicate", "transactions-duplicate");
        String validTopic = cfg.get("kafka.topic.valid", "transactions-valid");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps);
             KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps)) {

            consumer.subscribe(List.of(inputTopic));

            logger.info("Consumer started. Waiting for records... (inputTopic={})", inputTopic);

            while (!Thread.currentThread().isInterrupted()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));

                for (ConsumerRecord<String, String> record : records) {
                    String transactionId = record.key();
                    String event = record.value();

                    if (transactionId == null) {
                        logger.warn("Skipping record with null key at offset {}", record.offset());
                        continue;
                    }

                    if (seenTransactionIds.contains(transactionId)) {
                        logger.info("DUPLICATE detected -> {}", transactionId);
                        producer.send(new ProducerRecord<>(duplicateTopic, transactionId, event));
                    } else {
                        seenTransactionIds.add(transactionId);
                        logger.info("VALID transaction -> {}", transactionId);
                        producer.send(new ProducerRecord<>(validTopic, transactionId, event));
                    }
                }
            }
        }


    }

    // small helper class to resolve config values from system properties, environment, then properties file
    static class ConfigResolver {
        private final Properties fileProps;

        ConfigResolver(Properties fileProps) {
            this.fileProps = fileProps;
        }

        String get(String key, String defaultVal) {
            // system property
            String v = System.getProperty(key);
            if (v != null) return v;
            // env var: convert dots to underscores and upper-case
            String envKey = key.toUpperCase().replace('.', '_');
            v = System.getenv(envKey);
            if (v != null) return v;
            // properties file
            v = fileProps.getProperty(key);
            if (v != null) return v;
            return defaultVal;
        }
    }
}
