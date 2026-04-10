package com.dougdalo.kafka.connect.smt;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.StringJoiner;

import static org.junit.Assert.*;

public class JsonMinifierTransformTest {

    private JsonMinifierTransform<SinkRecord> transform;

    @Before
    public void setUp() {
        transform = new JsonMinifierTransform<>();
        transform.configure(Collections.singletonMap("field.names", "campo_teste"));
    }

    @After
    public void tearDown() {
        transform.close();
    }

    // --- Cenário 1: Happy path com schema ---
    @Test
    public void testHappyPathWithSchema() {
        String inflatedJson = "{\n  \"nome\" : \"João\",\n  \"idade\" : 30,\n  \"ativo\" : true\n}";
        String expectedJson = "{\"nome\":\"João\",\"idade\":30,\"ativo\":true}";

        Schema schema = SchemaBuilder.struct()
            .field("campo_teste", Schema.STRING_SCHEMA)
            .build();

        Struct struct = new Struct(schema).put("campo_teste", inflatedJson);

        SinkRecord record = new SinkRecord("topic", 0, null, null, schema, struct, 0);
        SinkRecord result = transform.apply(record);

        Struct resultStruct = (Struct) result.value();
        assertEquals(expectedJson, resultStruct.getString("campo_teste"));
    }

    // --- Cenário 2: JSON com escaped quotes ---
    @Test
    public void testJsonWithEscapedQuotes() {
        String json = "{  \"key\" :  \"value with \\\"quotes\\\"\"  }";

        Schema schema = SchemaBuilder.struct()
            .field("campo_teste", Schema.STRING_SCHEMA)
            .build();

        Struct struct = new Struct(schema).put("campo_teste", json);

        SinkRecord record = new SinkRecord("topic", 0, null, null, schema, struct, 0);
        SinkRecord result = transform.apply(record);

        Struct resultStruct = (Struct) result.value();
        String minified = resultStruct.getString("campo_teste");
        assertTrue(minified.contains("value with \\\"quotes\\\""));
        assertFalse(minified.contains("  "));
    }

    // --- Cenário 3: Campo inexistente no schema ---
    @Test
    public void testFieldNotInSchema() {
        Schema schema = SchemaBuilder.struct()
            .field("outro_campo", Schema.STRING_SCHEMA)
            .build();

        Struct struct = new Struct(schema).put("outro_campo", "valor");

        SinkRecord record = new SinkRecord("topic", 0, null, null, schema, struct, 0);
        SinkRecord result = transform.apply(record);

        assertNotNull(result);
        Struct resultStruct = (Struct) result.value();
        assertEquals("valor", resultStruct.getString("outro_campo"));
    }

    // --- Cenário 4: Campo com valor null ---
    @Test
    public void testFieldWithNullValue() {
        Schema schema = SchemaBuilder.struct()
            .field("campo_teste", Schema.OPTIONAL_STRING_SCHEMA)
            .build();

        Struct struct = new Struct(schema).put("campo_teste", null);

        SinkRecord record = new SinkRecord("topic", 0, null, null, schema, struct, 0);
        SinkRecord result = transform.apply(record);

        Struct resultStruct = (Struct) result.value();
        assertNull(resultStruct.get("campo_teste"));
    }

    // --- Cenário 5: Campo não-String ---
    @Test
    public void testNonStringField() {
        JsonMinifierTransform<SinkRecord> intTransform = new JsonMinifierTransform<>();
        intTransform.configure(Collections.singletonMap("field.names", "campo_int"));

        Schema schema = SchemaBuilder.struct()
            .field("campo_int", Schema.INT32_SCHEMA)
            .build();

        Struct struct = new Struct(schema).put("campo_int", 42);

        SinkRecord record = new SinkRecord("topic", 0, null, null, schema, struct, 0);
        SinkRecord result = intTransform.apply(record);

        Struct resultStruct = (Struct) result.value();
        assertEquals(42, resultStruct.get("campo_int"));
        intTransform.close();
    }

    // --- Cenário 6: JSON inválido ---
    @Test
    public void testInvalidJson() {
        String invalidJson = "not a json {{";

        Schema schema = SchemaBuilder.struct()
            .field("campo_teste", Schema.STRING_SCHEMA)
            .build();

        Struct struct = new Struct(schema).put("campo_teste", invalidJson);

        SinkRecord record = new SinkRecord("topic", 0, null, null, schema, struct, 0);
        SinkRecord result = transform.apply(record);

        Struct resultStruct = (Struct) result.value();
        assertEquals(invalidJson, resultStruct.getString("campo_teste"));
    }

    // --- Cenário 7: Múltiplos campos ---
    @Test
    public void testMultipleFields() {
        JsonMinifierTransform<SinkRecord> multiTransform = new JsonMinifierTransform<>();
        multiTransform.configure(Collections.singletonMap("field.names", "campo_a,campo_b"));

        String jsonA = "{  \"a\" :  1  }";
        String jsonB = "{  \"b\" :  2  }";

        Schema schema = SchemaBuilder.struct()
            .field("campo_a", Schema.STRING_SCHEMA)
            .field("campo_b", Schema.STRING_SCHEMA)
            .build();

        Struct struct = new Struct(schema)
            .put("campo_a", jsonA)
            .put("campo_b", jsonB);

        SinkRecord record = new SinkRecord("topic", 0, null, null, schema, struct, 0);
        SinkRecord result = multiTransform.apply(record);

        Struct resultStruct = (Struct) result.value();
        assertEquals("{\"a\":1}", resultStruct.getString("campo_a"));
        assertEquals("{\"b\":2}", resultStruct.getString("campo_b"));
        multiTransform.close();
    }

    // --- Cenário 8: Registro null ---
    @Test
    public void testNullRecord() {
        SinkRecord result = transform.apply(null);
        assertNull(result);
    }

    // --- Cenário 9: Modo schemaless (Map) ---
    @Test
    public void testSchemalessMode() {
        String json = "{  \"key\" :  \"value\"  }";

        Map<String, Object> map = new HashMap<>();
        map.put("campo_teste", json);
        map.put("outro", "intocado");

        SinkRecord record = new SinkRecord("topic", 0, null, null, null, map, 0);
        SinkRecord result = transform.apply(record);

        @SuppressWarnings("unchecked")
        Map<String, Object> resultMap = (Map<String, Object>) result.value();
        assertEquals("{\"key\":\"value\"}", resultMap.get("campo_teste"));
        assertEquals("intocado", resultMap.get("outro"));
    }

    // --- Cenário 10: Idempotência ---
    @Test
    public void testIdempotency() {
        String compactJson = "{\"key\":\"value\",\"num\":42}";

        Schema schema = SchemaBuilder.struct()
            .field("campo_teste", Schema.STRING_SCHEMA)
            .build();

        Struct struct = new Struct(schema).put("campo_teste", compactJson);

        SinkRecord record = new SinkRecord("topic", 0, null, null, schema, struct, 0);
        SinkRecord result = transform.apply(record);

        Struct resultStruct = (Struct) result.value();
        assertEquals(compactJson, resultStruct.getString("campo_teste"));
    }

    // --- Cenário 11: JSON aninhado profundo ---
    @Test
    public void testDeeplyNestedJson() {
        String deepJson = "{\n" +
            "  \"level1\" : {\n" +
            "    \"level2\" : {\n" +
            "      \"level3\" : {\n" +
            "        \"level4\" : {\n" +
            "          \"level5\" : {\n" +
            "            \"value\" : \"deep\"\n" +
            "          }\n" +
            "        }\n" +
            "      }\n" +
            "    }\n" +
            "  }\n" +
            "}";

        Schema schema = SchemaBuilder.struct()
            .field("campo_teste", Schema.STRING_SCHEMA)
            .build();

        Struct struct = new Struct(schema).put("campo_teste", deepJson);

        SinkRecord record = new SinkRecord("topic", 0, null, null, schema, struct, 0);
        SinkRecord result = transform.apply(record);

        Struct resultStruct = (Struct) result.value();
        String minified = resultStruct.getString("campo_teste");
        assertEquals("{\"level1\":{\"level2\":{\"level3\":{\"level4\":{\"level5\":{\"value\":\"deep\"}}}}}}", minified);
    }

    // --- Cenário 12: Arrays grandes ---
    @Test
    public void testLargeArrays() {
        StringJoiner joiner = new StringJoiner(" , ");
        for (int i = 0; i < 150; i++) {
            joiner.add(String.valueOf(i));
        }
        String largeArrayJson = "[  " + joiner.toString() + "  ]";

        Schema schema = SchemaBuilder.struct()
            .field("campo_teste", Schema.STRING_SCHEMA)
            .build();

        Struct struct = new Struct(schema).put("campo_teste", largeArrayJson);

        SinkRecord record = new SinkRecord("topic", 0, null, null, schema, struct, 0);
        SinkRecord result = transform.apply(record);

        Struct resultStruct = (Struct) result.value();
        String minified = resultStruct.getString("campo_teste");
        assertTrue(minified.startsWith("[0,1,2,"));
        assertTrue(minified.endsWith(",149]"));
        assertTrue(minified.length() < largeArrayJson.length());
    }
}
