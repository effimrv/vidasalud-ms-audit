package com.vidasalud.audit.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.vidasalud.audit.auditoria.EntradaAuditoria;
import com.vidasalud.audit.auditoria.KafkaTimelineProperties;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.Map;

/** Declara el tópico audit.timeline al arrancar (KafkaAdmin lo crea si no existe). */
@Configuration
@EnableConfigurationProperties(KafkaTimelineProperties.class)
public class KafkaTimelineConfig {

    @Bean
    public NewTopic topicoTimeline(KafkaTimelineProperties props) {
        return TopicBuilder.name(props.nombre())
                .partitions(props.particiones())
                .replicas(props.replicas())
                .configs(props.configuracion())
                .build();
    }

    /** Productor con fechas ISO-8601 y sin cabeceras de tipo Java. */
    @Bean
    public KafkaTemplate<String, EntradaAuditoria> kafkaTemplate(KafkaProperties propiedades, ObjectMapper objectMapper) {
        Map<String, Object> config = propiedades.buildProducerProperties(null);
        config.remove(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG);
        config.remove(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG);
        // Los ajustes JSON los fija el código (setter); no pueden venir también de las propiedades.
        config.keySet().removeIf(clave -> clave.startsWith("spring.json"));
        // Copia con fechas como texto ISO-8601, sin depender de la configuración global de Jackson.
        ObjectMapper mapper = objectMapper.copy().disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        JsonSerializer<EntradaAuditoria> json = new JsonSerializer<>(mapper);
        json.setAddTypeInfo(false);
        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(config, new StringSerializer(), json));
    }
}
