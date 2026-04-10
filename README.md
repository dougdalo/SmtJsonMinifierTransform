# JSON Minifier SMT for Kafka Connect

A custom **Single Message Transform (SMT)** for Apache Kafka Connect that minifies JSON string fields within records, reducing payload size before delivery to Sink Connectors. Built to prevent critical `OutOfMemoryError` failures caused by large, whitespace-inflated JSON payloads.

---

## The Problem

Some Sink Connectors (notably the Snowflake Sink) concatenate all records in a batch into a single `String` via `StringBuilder` to build SQL statements. When JSON fields arrive "inflated" with whitespace, indentation, and newlines, the resulting string can exceed Java's `Integer.MAX_VALUE` limit (~2.1 GB), causing:

```
java.lang.OutOfMemoryError: Required array length 2147483639 + 13439 is too large
```

Increasing `batch.size` or tuning JVM heap does not solve the root cause -- the raw payload is simply too large. The data itself is valid; it just carries unnecessary formatting bytes.

## The Solution

**JsonMinifierTransform** sits in the Kafka Connect transformation pipeline and compacts JSON fields **before** they reach the Sink Connector:

```
Kafka Topic -> Deserializer -> [JsonMinifierTransform] -> Sink Connector -> Destination
```

It uses the **Jackson** JSON parser (`ObjectMapper.readTree` + `writeValueAsString`) to safely strip all structural whitespace while preserving data integrity -- including spaces inside string values. This approach is fundamentally safer than regex-based stripping, which cannot distinguish structural whitespace from meaningful content.

---

## Features

- **Schema-aware and schemaless** -- works with both `Struct` (Avro/JSON with schema) and `Map` (schemaless) record formats.
- **Multi-field support** -- configure one or more fields to minify in a single transform instance.
- **Fail-safe by design** -- if JSON parsing fails on any field, the original value is preserved and the connector continues without interruption.
- **Reduction metrics** -- logs field-level before/after sizes and reduction percentage at `DEBUG` level for production observability.
- **Zero data mutation** -- only whitespace is removed; JSON structure and values remain identical.

---

## Requirements

| Dependency | Version |
|---|---|
| Java | 11+ |
| Apache Kafka Connect | 3.x+ |

Jackson and SLF4J are provided by the Kafka Connect runtime and are **not** bundled in the artifact.

---

## Installation

### Build

```bash
mvn clean package
```

This produces two artifacts in `target/`:

| File | Description |
|---|---|
| `json-minifier-smt-1.0.1.jar` | Thin JAR (no dependencies) |
| `json-minifier-smt-1.0.1-jar-with-dependencies.jar` | **Uber JAR -- use this for deployment** |

### Deploy

Copy the uber JAR to your Kafka Connect `plugin.path` directory and restart the worker:

```bash
cp target/json-minifier-smt-1.0.1-jar-with-dependencies.jar /opt/kafka-connect/plugins/

# Restart the Kafka Connect worker
systemctl restart kafka-connect
```

Verify the plugin was loaded:

```bash
curl -s http://localhost:8083/connector-plugins | jq '.[] | select(.class | contains("JsonMinifier"))'
```

For **Kubernetes** deployments, include the JAR in your Docker image:

```dockerfile
FROM confluentinc/cp-kafka-connect:7.5.0
COPY target/json-minifier-smt-1.0.1-jar-with-dependencies.jar \
     /usr/share/confluent-hub-components/json-minifier-smt/
```

---

## Configuration

### Properties

| Property | Type | Required | Description |
|---|---|---|---|
| `transforms.jsonMinify.type` | String | Yes | `com.dougdalo.kafka.connect.smt.JsonMinifierTransform` |
| `transforms.jsonMinify.field.names` | List | Yes | Comma-separated list of fields containing JSON strings to minify |

### Example: Single Field

```json
{
  "name": "snowflake-sink-connector",
  "config": {
    "connector.class": "com.snowflake.kafka.connector.SnowflakeSinkConnector",
    "topics": "cdc.orders",
    "transforms": "jsonMinify",
    "transforms.jsonMinify.type": "com.dougdalo.kafka.connect.smt.JsonMinifierTransform",
    "transforms.jsonMinify.field.names": "jsn_simulacao_motor"
  }
}
```

### Example: Multiple Fields

```json
{
  "transforms": "jsonMinify",
  "transforms.jsonMinify.type": "com.dougdalo.kafka.connect.smt.JsonMinifierTransform",
  "transforms.jsonMinify.field.names": "jsn_simulacao_motor,jsn_resposta_bureau,jsn_dados_cliente"
}
```

---

## Observability

Enable `DEBUG` logging for the transform class to see per-field reduction metrics:

```
[JsonMinifierTransform] field=jsn_simulacao_motor before=482931 after=289102 reduction=40.1%
```

Any parsing failures are logged at `WARN` level with the field name and error message. The original value is always preserved on failure.

---

## How It Works

1. The SMT receives a record from the Kafka Connect pipeline.
2. For each configured field, it reads the `String` value.
3. Jackson parses the JSON (`readTree`) and re-serializes it compactly (`writeValueAsString`).
4. The minified value replaces the original in a **new** record (the original is never mutated).
5. If any step fails, the original value is kept and a warning is logged.

---

## License

This project is provided as-is for internal use.
