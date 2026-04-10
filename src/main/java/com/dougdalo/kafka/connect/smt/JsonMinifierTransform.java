package com.dougdalo.kafka.connect.smt;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.transforms.Transformation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class JsonMinifierTransform<R extends ConnectRecord<R>> implements Transformation<R> {

    private static final Logger LOG = LoggerFactory.getLogger(JsonMinifierTransform.class);

    private final ObjectMapper objectMapper = new ObjectMapper();
    private List<String> fieldNames;

    @Override
    public void configure(Map<String, ?> configs) {
        Map<String, Object> parsedConfig = JsonMinifierConfig.configDef().parse(configs);
        @SuppressWarnings("unchecked")
        List<String> names = (List<String>) parsedConfig.get(JsonMinifierConfig.FIELD_NAMES_CONFIG);
        this.fieldNames = names;
    }

    @Override
    public R apply(R record) {
        if (record == null) {
            return null;
        }

        try {
            Object value = record.value();
            if (value == null) {
                return record;
            }

            if (record.valueSchema() != null) {
                return applyWithSchema(record);
            } else {
                return applySchemaless(record);
            }
        } catch (Exception e) {
            LOG.warn("[JsonMinifierTransform] Erro inesperado ao processar registro. Mantendo original. Erro: {}",
                e.getMessage());
            return record;
        }
    }

    private R applyWithSchema(R record) {
        Struct originalStruct = (Struct) record.value();
        Struct newStruct = new Struct(record.valueSchema());

        for (Field field : record.valueSchema().fields()) {
            newStruct.put(field, originalStruct.get(field));
        }

        for (String fieldName : fieldNames) {
            Field field = record.valueSchema().field(fieldName);
            if (field == null) {
                LOG.warn("[JsonMinifierTransform] Campo '{}' não existe no schema. Ignorando.", fieldName);
                continue;
            }

            Object fieldValue = newStruct.get(field);
            if (fieldValue == null) {
                continue;
            }

            if (!(fieldValue instanceof String)) {
                LOG.warn("[JsonMinifierTransform] Campo '{}' não é do tipo String (tipo: {}). Ignorando.",
                    fieldName, fieldValue.getClass().getSimpleName());
                continue;
            }

            String minified = minifyJson(fieldName, (String) fieldValue);
            newStruct.put(field, minified);
        }

        return record.newRecord(
            record.topic(),
            record.kafkaPartition(),
            record.keySchema(),
            record.key(),
            record.valueSchema(),
            newStruct,
            record.timestamp()
        );
    }

    @SuppressWarnings("unchecked")
    private R applySchemaless(R record) {
        Map<String, Object> originalMap = (Map<String, Object>) record.value();
        Map<String, Object> newMap = new HashMap<>(originalMap);

        for (String fieldName : fieldNames) {
            if (!newMap.containsKey(fieldName)) {
                continue;
            }

            Object fieldValue = newMap.get(fieldName);
            if (fieldValue == null) {
                continue;
            }

            if (!(fieldValue instanceof String)) {
                continue;
            }

            String minified = minifyJson(fieldName, (String) fieldValue);
            newMap.put(fieldName, minified);
        }

        return record.newRecord(
            record.topic(),
            record.kafkaPartition(),
            record.keySchema(),
            record.key(),
            null,
            newMap,
            record.timestamp()
        );
    }

    private String minifyJson(String fieldName, String json) {
        try {
            int before = json.length();
            JsonNode tree = objectMapper.readTree(json);
            String minified = objectMapper.writeValueAsString(tree);
            int after = minified.length();

            if (LOG.isDebugEnabled()) {
                double reduction = (1.0 - (double) after / before) * 100;
                LOG.debug("[JsonMinifierTransform] field={} before={} after={} reduction={:.1f}%",
                    fieldName, before, after, reduction);
            }

            return minified;
        } catch (Exception e) {
            LOG.warn("[JsonMinifierTransform] Falha ao minificar campo '{}'. Mantendo valor original. Erro: {}",
                fieldName, e.getMessage());
            return json;
        }
    }

    @Override
    public ConfigDef config() {
        return JsonMinifierConfig.configDef();
    }

    @Override
    public void close() {
        // Nenhum recurso a liberar
    }
}
