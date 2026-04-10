package com.dougdalo.kafka.connect.smt;

import org.apache.kafka.common.config.ConfigDef;

public class JsonMinifierConfig {

    public static final String FIELD_NAMES_CONFIG = "field.names";
    public static final String FIELD_NAMES_DOC =
        "Lista de campos (separados por vírgula) cujo conteúdo JSON String será minificado.";

    public static ConfigDef configDef() {
        return new ConfigDef()
            .define(
                FIELD_NAMES_CONFIG,
                ConfigDef.Type.LIST,
                ConfigDef.NO_DEFAULT_VALUE,
                ConfigDef.Importance.HIGH,
                FIELD_NAMES_DOC
            );
    }
}
