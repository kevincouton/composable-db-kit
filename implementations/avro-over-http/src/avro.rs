//! Avro response encoding: derive a writer schema from the Arrow result
//! schema and row-encode `RecordBatch`es into an Avro **object container file**
//! via `apache-avro`'s `Writer`.
//!
//! ## Arrow → Avro type mapping
//!
//! ```text
//! Int64                        → long
//! Int32                        → int
//! Float64                      → double
//! Utf8 / LargeUtf8 / Utf8View  → string   (view/large variants cast to Utf8 first)
//! Dictionary<_, Utf8>          → string   (GROUP BY keys — cast to Utf8 first)
//! Boolean                      → boolean
//! Timestamp(any unit, any tz)  → {"type":"long","logicalType":"timestamp-millis"}
//!                                (columns cast to Timestamp(Millisecond) first)
//! ```
//!
//! Everything else is rejected with an explicit error rather than silently
//! stringified.
//!
//! Two schema-level decisions, both deliberate:
//!
//! 1. **Every field is a nullable union `["null", T]`** (null first). SQL
//!    result nullability is unreliable, and non-finite floats encode as null,
//!    so the wire schema is conservative. Avro field order matches Arrow
//!    column order, so readers can zip fields with the JSON `columns` list.
//! 2. **Field names are sanitized** to Avro's `[A-Za-z_][A-Za-z0-9_]*` with
//!    deduplication — SQL result names like `count(*)` are not valid Avro
//!    names. The JSON path always returns the original Arrow names.

use std::collections::HashSet;

use anyhow::{bail, Context, Result};
use apache_avro::types::{Record, Value};
use apache_avro::Writer;
use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, StringArray,
    TimestampMillisecondArray,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Schema, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use serde_json::{json, Value as JsonValue};

/// Avro record name for query results (fixed; only field names vary per query).
pub const RECORD_NAME: &str = "QueryResult";

/// Sanitize a SQL result column name into a valid, unique Avro field name.
fn sanitize_name(name: &str, used: &mut HashSet<String>) -> String {
    // Avro names must start with [A-Za-z_]; prefix (don't drop) a leading digit
    // so the original text stays recognizable ("9lives" -> "_9lives").
    let mut out = String::with_capacity(name.len() + 1);
    if name.chars().next().is_some_and(|c| c.is_ascii_digit()) {
        out.push('_');
    }
    // Any position: alphanumerics and underscores pass, everything else becomes
    // '_'. The leading-digit rule is handled by the prefix above.
    for ch in name.chars() {
        let ok = ch.is_ascii_alphanumeric() || ch == '_';
        out.push(if ok { ch } else { '_' });
    }
    if out.is_empty() {
        out.push('_');
    }
    let base = out.clone();
    let mut n = 1;
    while !used.insert(out.clone()) {
        out = format!("{base}_{n}");
        n += 1;
    }
    out
}

/// Normalize an Arrow type into the type we actually encode (casting the
/// column data to match). Returns the *target* Arrow type.
fn normalized_type(dt: &DataType) -> Result<DataType> {
    Ok(match dt {
        DataType::Int64 | DataType::Int32 | DataType::Float64 | DataType::Boolean => dt.clone(),
        DataType::Utf8 => DataType::Utf8,
        // DF46 returns Utf8View for parquet strings and LargeUtf8 for some
        // sources; dictionary-encode GROUP BY keys (utf8 values) too.
        DataType::LargeUtf8 | DataType::Utf8View => DataType::Utf8,
        DataType::Dictionary(_, _) => DataType::Utf8,
        // All timestamp units funnel through timestamp-millis on the wire.
        DataType::Timestamp(_, tz) => DataType::Timestamp(TimeUnit::Millisecond, tz.clone()),
        other => bail!("unsupported column type for Avro serialization: {other}"),
    })
}

/// Avro schema fragment for a normalized Arrow type.
fn avro_type_for(dt: &DataType) -> Result<JsonValue> {
    Ok(match dt {
        DataType::Int64 => json!("long"),
        DataType::Int32 => json!("int"),
        DataType::Float64 => json!("double"),
        DataType::Boolean => json!("boolean"),
        DataType::Utf8 => json!("string"),
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            json!({"type": "long", "logicalType": "timestamp-millis"})
        }
        other => bail!("cannot map Arrow type to Avro: {other}"),
    })
}

/// Derive the Avro writer schema (as JSON) from an Arrow result schema.
///
/// All fields are nullable unions `["null", T]` with `"default": null`; field
/// names are sanitized and deduplicated (see module docs).
pub fn writer_schema_json(schema: &Schema) -> Result<JsonValue> {
    let mut used = HashSet::new();
    let fields: Vec<JsonValue> = schema
        .fields()
        .iter()
        .map(|f| {
            let target = normalized_type(f.data_type())?;
            let avro_t = avro_type_for(&target)?;
            Ok(json!({
                "name": sanitize_name(f.name(), &mut used),
                "type": ["null", avro_t],
                "default": null,
            }))
        })
        .collect::<Result<_>>()?;
    Ok(json!({
        "type": "record",
        "name": RECORD_NAME,
        "namespace": "kit.avro_over_http",
        "fields": fields,
    }))
}

/// Extract per-cell Avro values from an ALREADY-normalized column
/// (Utf8 strings, Timestamp(Millisecond) timestamps). `None` = SQL NULL.
fn column_avro_values(array: &ArrayRef) -> Result<Vec<Option<Value>>> {
    Ok(match array.data_type() {
        DataType::Int64 => array
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .iter()
            .map(|v| v.map(Value::Long))
            .collect(),
        DataType::Int32 => array
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .iter()
            .map(|v| v.map(Value::Int))
            .collect(),
        DataType::Float64 => array
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .iter()
            // Non-finite floats have no Avro double representation we want on
            // the wire; null them (the field is a nullable union).
            .map(|v| v.filter(|f| f.is_finite()).map(Value::Double))
            .collect(),
        DataType::Boolean => array
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap()
            .iter()
            .map(|v| v.map(Value::Boolean))
            .collect(),
        DataType::Utf8 => array
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .iter()
            .map(|v| v.map(|s| Value::String(s.to_string())))
            .collect(),
        DataType::Timestamp(TimeUnit::Millisecond, _) => array
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap()
            .iter()
            .map(|v| v.map(Value::TimestampMillis))
            .collect(),
        other => bail!("column not normalized for Avro encoding: {other}"),
    })
}

/// Encode result batches as an Avro object container file (header + blocks),
/// ready to be an HTTP response body. Returns the container bytes.
pub fn encode_batches(batches: &[RecordBatch]) -> Result<Vec<u8>> {
    let schema = batches
        .first()
        .map(|b| b.schema())
        .context("query returned no batches (empty result set)")?;

    // Sanitized names, in column order (matches writer_schema_json).
    let mut used = HashSet::new();
    let names: Vec<String> = schema
        .fields()
        .iter()
        .map(|f| sanitize_name(f.name(), &mut used))
        .collect();

    // Per-column normalization plan (target Arrow type per column).
    let plan: Vec<DataType> = schema
        .fields()
        .iter()
        .map(|f| normalized_type(f.data_type()))
        .collect::<Result<_>>()?;

    let schema_json = writer_schema_json(&schema)?;
    let avro_schema = apache_avro::Schema::parse_str(&schema_json.to_string())
        .context("parsing derived Avro writer schema")?;

    let mut writer = Writer::new(&avro_schema, Vec::new());
    for batch in batches {
        // Cast each column to its normalized type (Utf8View/LargeUtf8/
        // dictionary → Utf8; timestamps → millisecond).
        let cols: Vec<Vec<Option<Value>>> = (0..batch.num_columns())
            .map(|i| {
                let col = batch.column(i);
                let normalized = if col.data_type() == &plan[i] {
                    col.clone()
                } else {
                    cast(col, &plan[i])?
                };
                column_avro_values(&normalized)
            })
            .collect::<Result<_>>()?;

        for r in 0..batch.num_rows() {
            let mut record = Record::new(writer.schema()).context("building Avro record")?;
            for (i, vals) in cols.iter().enumerate() {
                let cell = match &vals[r] {
                    None => Value::Union(0, Box::new(Value::Null)),
                    Some(v) => Value::Union(1, Box::new(v.clone())),
                };
                record.put(names[i].as_str(), cell);
            }
            writer
                .append(record)
                .context("appending row to Avro container")?;
        }
    }
    writer.into_inner().context("finalizing Avro container")
}

// ---------------------------------------------------------------------------
// Unit tests (schema derivation + sanitization)
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{Field, SchemaRef, TimeUnit};
    use std::sync::Arc;

    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8View, true),
            Field::new("score", DataType::Float64, true),
            Field::new("active", DataType::Boolean, true),
            Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        ]))
    }

    #[test]
    fn arrow_schema_maps_to_expected_avro_types() {
        let json = writer_schema_json(&test_schema()).unwrap();
        assert_eq!(json["type"], json!("record"));
        assert_eq!(json["name"], json!(RECORD_NAME));
        let fields = json["fields"].as_array().unwrap();
        assert_eq!(fields.len(), 5);
        // Every field is a ["null", T] union with default null.
        for f in fields {
            assert_eq!(f["type"][0], json!("null"));
            assert_eq!(f["default"], JsonValue::Null);
        }
        assert_eq!(fields[0]["type"][1], json!("long")); // id
        assert_eq!(fields[1]["type"][1], json!("string")); // name (Utf8View)
        assert_eq!(fields[2]["type"][1], json!("double")); // score
        assert_eq!(fields[3]["type"][1], json!("boolean")); // active
        assert_eq!(
            fields[4]["type"][1],
            json!({"type": "long", "logicalType": "timestamp-millis"}) // ts (us → ms)
        );
        // The derived schema must parse as a valid Avro schema.
        apache_avro::Schema::parse_str(&json.to_string()).unwrap();
    }

    #[test]
    fn sql_names_are_sanitized_and_deduplicated() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("count(*)", DataType::Int64, true),
            Field::new("user id", DataType::Int64, true),
            Field::new("user-id", DataType::Int64, true),
            Field::new("9lives", DataType::Int64, true),
        ]));
        let json = writer_schema_json(&schema).unwrap();
        let names: Vec<&str> = json["fields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, vec!["count___", "user_id", "user_id_1", "_9lives"]);
        apache_avro::Schema::parse_str(&json.to_string()).unwrap();
    }

    #[test]
    fn unsupported_type_errors() {
        let schema = Arc::new(Schema::new(vec![Field::new("d", DataType::Date32, true)]));
        assert!(writer_schema_json(&schema).is_err());
    }
}
