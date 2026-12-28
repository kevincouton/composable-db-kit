//! Arrow `RecordBatch` -> Avro Object Container File (`.avro`) conversion using
//! `apache-avro` 0.17 (`Writer` with selectable `Codec`).
//!
//! Strings are normalized to `DataType::Utf8` before encoding (Parquet scans in
//! DF46 emit `Utf8View`; dictionary keys emit `Dictionary`). Block size defaults
//! to 1 MiB rather than apache-avro's 16 KiB default so codec compression is
//! measured over realistically sized Avro blocks.

use std::fs::File;
use std::path::Path;

use anyhow::{bail, Context, Result};
use apache_avro::types::{Record, Value};
use apache_avro::{Codec, Schema, Writer};
use arrow::array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, StringArray,
};
use arrow::datatypes::{DataType, Schema as ArrowSchema};
use arrow::record_batch::RecordBatch;
use serde_json::{json, Value as JsonValue};

/// Avro container block size used by the lab (1 MiB).
pub const AVRO_BLOCK_SIZE: usize = 1 << 20;

/// Supported Avro codec names normalized to canonical labels + `Codec`.
pub fn avro_codec(name: &str) -> Result<(&'static str, Codec)> {
    match name.trim().to_ascii_lowercase().as_str() {
        "null" | "none" | "uncompressed" => Ok(("null", Codec::Null)),
        "deflate" => Ok(("deflate", Codec::Deflate)),
        "snappy" => Ok(("snappy", Codec::Snappy)),
        other => bail!("unsupported Avro codec '{other}' (expected null|deflate|snappy)"),
    }
}

/// Normalize an Arrow type to one directly encodable in Avro.
pub fn normalized_arrow_type(dt: &DataType) -> Result<DataType> {
    Ok(match dt {
        DataType::Int64 | DataType::Int32 | DataType::Float64 | DataType::Boolean => dt.clone(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => DataType::Utf8,
        DataType::Dictionary(_, _) => DataType::Utf8,
        other => bail!("unsupported Arrow type for Avro conversion: {other}"),
    })
}

fn avro_type_json(dt: &DataType) -> Result<JsonValue> {
    Ok(match dt {
        DataType::Int64 => json!("long"),
        DataType::Int32 => json!("int"),
        DataType::Float64 => json!("double"),
        DataType::Boolean => json!("boolean"),
        DataType::Utf8 => json!("string"),
        other => bail!("cannot map normalized Arrow type {other} to Avro"),
    })
}

/// Build an Avro record schema mirroring Arrow field names and nullability.
pub fn avro_schema_for(arrow_schema: &ArrowSchema) -> Result<Schema> {
    let fields: Vec<JsonValue> = arrow_schema
        .fields()
        .iter()
        .map(|f| {
            let norm = normalized_arrow_type(f.data_type())?;
            let base = avro_type_json(&norm)?;
            Ok(if f.is_nullable() {
                json!({ "name": f.name(), "type": ["null", base], "default": null })
            } else {
                json!({ "name": f.name(), "type": base })
            })
        })
        .collect::<Result<_>>()?;
    let json = json!({
        "type": "record",
        "name": "StorageFormatLabRow",
        "namespace": "kit.storage_format_lab",
        "fields": fields,
    });
    Schema::parse_str(&json.to_string()).context("parsing generated Avro schema")
}

fn nonnull_values(array: &ArrayRef) -> Result<Vec<Option<Value>>> {
    Ok(match array.data_type() {
        DataType::Int64 => array
            .as_any()
            .downcast_ref::<Int64Array>()
            .context("downcasting Int64Array")?
            .iter()
            .map(|v| v.map(Value::Long))
            .collect(),
        DataType::Int32 => array
            .as_any()
            .downcast_ref::<Int32Array>()
            .context("downcasting Int32Array")?
            .iter()
            .map(|v| v.map(Value::Int))
            .collect(),
        DataType::Float64 => array
            .as_any()
            .downcast_ref::<Float64Array>()
            .context("downcasting Float64Array")?
            .iter()
            .map(|v| v.map(Value::Double))
            .collect(),
        DataType::Boolean => array
            .as_any()
            .downcast_ref::<BooleanArray>()
            .context("downcasting BooleanArray")?
            .iter()
            .map(|v| v.map(Value::Boolean))
            .collect(),
        DataType::Utf8 => array
            .as_any()
            .downcast_ref::<StringArray>()
            .context("downcasting StringArray")?
            .iter()
            .map(|v| v.map(|s| Value::String(s.to_string())))
            .collect(),
        other => bail!("unexpected normalized type {other}"),
    })
}

/// Write batches into a single Avro OCF at `path` using `codec_name`.
pub fn write_avro_file(path: &Path, batches: &[RecordBatch], codec_name: &str) -> Result<usize> {
    let (_, codec) = avro_codec(codec_name)?;
    let first = batches
        .first()
        .context("cannot write Avro file from zero batches")?;
    let schema = avro_schema_for(first.schema().as_ref())?;
    let owned_names: Vec<String> = first
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let nullable: Vec<bool> = first
        .schema()
        .fields()
        .iter()
        .map(|f| f.is_nullable())
        .collect();

    let file = File::create(path).with_context(|| format!("creating {}", path.display()))?;
    let mut writer: Writer<File> = Writer::builder()
        .schema(&schema)
        .writer(file)
        .codec(codec)
        .block_size(AVRO_BLOCK_SIZE)
        .build();

    let mut rows_written = 0usize;
    for batch in batches {
        let mut cols: Vec<Vec<Option<Value>>> = Vec::with_capacity(batch.num_columns());
        for i in 0..batch.num_columns() {
            let col = batch.column(i);
            let target = normalized_arrow_type(col.data_type())?;
            let norm = if col.data_type() == &target {
                col.clone()
            } else {
                arrow::compute::cast(col, &target)?
            };
            cols.push(nonnull_values(&norm)?);
        }

        for r in 0..batch.num_rows() {
            let mut record = Record::new(writer.schema()).context("creating Avro record")?;
            for (i, values) in cols.iter().enumerate() {
                let cell = match &values[r] {
                    Some(v) if nullable[i] => Value::Union(1, Box::new(v.clone())),
                    None => Value::Union(0, Box::new(Value::Null)),
                    Some(v) => v.clone(),
                };
                record.put(owned_names[i].as_str(), cell);
            }
            writer.append(record).context("appending Avro record")?;
            rows_written += 1;
        }
    }
    writer.into_inner().context("finalizing Avro OCF")?;
    Ok(rows_written)
}
