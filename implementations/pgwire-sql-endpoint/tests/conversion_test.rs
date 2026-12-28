//! Unit tests for the batch -> pgwire-rows conversion (network-free, CI-safe).
//!
//! Covers every supported Arrow type, nulls, DataFusion's dictionary-encoded
//! Utf8 group keys, and the never-panic error path for unsupported types.

use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, BooleanArray, DictionaryArray, Float64Array, Int32Array, Int64Array, StringArray,
    TimestampMicrosecondArray, TimestampMillisecondArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Schema, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use pgwire::api::Type;
use pgwire_sql_endpoint::datagen::BASE_TS_MILLIS;
use pgwire_sql_endpoint::wire::{encode_rows, field_infos, pg_type_for_arrow};

fn sample_batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("qty", DataType::Int32, true),
        Field::new("value", DataType::Float64, true),
        Field::new("label", DataType::Utf8, true),
        Field::new("flag", DataType::Boolean, true),
        Field::new(
            "ts_ms",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            true,
        ),
        Field::new(
            "ts_us",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        ),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![Some(1), None, Some(3)])) as ArrayRef,
            Arc::new(Int32Array::from(vec![Some(10), Some(20), None])) as ArrayRef,
            Arc::new(Float64Array::from(vec![Some(1.5), Some(2.5), Some(3.5)])) as ArrayRef,
            Arc::new(StringArray::from(vec![Some("a"), Some("b"), None])) as ArrayRef,
            Arc::new(BooleanArray::from(vec![
                Some(true),
                Some(false),
                Some(true),
            ])) as ArrayRef,
            Arc::new(TimestampMillisecondArray::from(vec![
                Some(BASE_TS_MILLIS),
                None,
                Some(BASE_TS_MILLIS + 1_000),
            ])) as ArrayRef,
            Arc::new(TimestampMicrosecondArray::from(vec![
                Some(BASE_TS_MILLIS * 1_000),
                Some(BASE_TS_MILLIS * 1_000 + 42),
                None,
            ])) as ArrayRef,
        ],
    )
    .unwrap()
}

#[test]
fn arrow_type_mapping_covers_supported_types() {
    assert_eq!(pg_type_for_arrow(&DataType::Int64).unwrap(), Type::INT8);
    assert_eq!(pg_type_for_arrow(&DataType::Int32).unwrap(), Type::INT4);
    assert_eq!(pg_type_for_arrow(&DataType::Float64).unwrap(), Type::FLOAT8);
    assert_eq!(pg_type_for_arrow(&DataType::Utf8).unwrap(), Type::TEXT);
    assert_eq!(pg_type_for_arrow(&DataType::LargeUtf8).unwrap(), Type::TEXT);
    assert_eq!(pg_type_for_arrow(&DataType::Boolean).unwrap(), Type::BOOL);
    assert_eq!(
        pg_type_for_arrow(&DataType::Timestamp(TimeUnit::Millisecond, None)).unwrap(),
        Type::TIMESTAMP
    );
    assert_eq!(
        pg_type_for_arrow(&DataType::Timestamp(TimeUnit::Microsecond, None)).unwrap(),
        Type::TIMESTAMP
    );

    let err = pg_type_for_arrow(&DataType::Decimal128(10, 2)).unwrap_err();
    assert!(
        err.contains("unsupported arrow type"),
        "unexpected error: {err}"
    );
}

#[test]
fn field_infos_names_the_offending_column() {
    let schema = Schema::new(vec![
        Field::new("ok", DataType::Int64, true),
        Field::new("bad", DataType::Date32, true),
    ]);
    let err = field_infos(&schema).unwrap_err();
    assert!(err.contains("column 'bad'"), "unexpected error: {err}");
}

#[test]
fn encode_rows_produces_one_row_per_batch_row() {
    let batch = sample_batch();
    let n = batch.num_rows();
    let (fields, rows) = encode_rows(batch.schema().as_ref(), &[batch]).unwrap();
    assert_eq!(fields.len(), 7);
    assert_eq!(rows.len(), n);
}

#[test]
fn dictionary_encoded_utf8_group_keys_are_encoded() {
    // DataFusion dictionary-encodes Utf8 GROUP BY keys; conversion must handle it.
    let schema = Arc::new(Schema::new(vec![
        Field::new(
            "category",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            false,
        ),
        Field::new("c", DataType::Int64, false),
    ]));
    let keys: ArrayRef = Arc::new(StringArray::from(vec!["cat-0", "cat-1"]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(
                DictionaryArray::<Int32Type>::try_new(Int32Array::from(vec![0, 1, 0]), keys)
                    .unwrap(),
            ) as ArrayRef,
            Arc::new(Int64Array::from(vec![10, 20, 30])) as ArrayRef,
        ],
    )
    .unwrap();

    let (fields, rows) = encode_rows(batch.schema().as_ref(), &[batch]).unwrap();
    assert_eq!(fields[0].datatype(), &Type::TEXT);
    assert_eq!(rows.len(), 3);
}

#[test]
fn unsupported_type_is_an_error_not_a_panic() {
    use datafusion::arrow::array::Date32Array;

    let schema = Arc::new(Schema::new(vec![Field::new("d", DataType::Date32, true)]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(Date32Array::from(vec![1, 2, 3]))])
        .expect("build Date32 batch");
    let result = encode_rows(batch.schema().as_ref(), &[batch]);
    let err = result.unwrap_err();
    assert!(
        err.contains("unsupported arrow type"),
        "unexpected error: {err}"
    );
}
