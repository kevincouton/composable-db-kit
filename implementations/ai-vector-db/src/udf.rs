//! SQL face: `l2_distance(vec, [..])` as a DataFusion 46 scalar UDF.
//!
//! The UDF reuses the exact same distance math as the store's brute-force
//! scan (single source of truth in [`squared_l2`]), so the engine's direct
//! `top_k` and the SQL path can never drift apart.
//!
//! The signature is deliberately `Signature::any(2)`: SQL array literals
//! arrive as `List(Float64)` scalars while table columns are
//! `FixedSizeList(Float32, dim)` — coercing inside `invoke` keeps both
//! working without depending on DataFusion's type-coercion rules for lists.

use std::any::Any;
use std::fmt::Debug;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, FixedSizeListArray, Float32Array, Float64Array, ListArray};
use arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

/// Name the function is registered under in SQL; `distance` is registered as
/// an alias by the engine.
pub const DISTANCE_FN: &str = "l2_distance";

/// Squared L2 distance between two equal-length vectors.
///
/// Single source of truth for both the store's `top_k` scan and the SQL UDF.
pub fn squared_l2(a: &[f32], b: &[f32]) -> f32 {
    a.iter()
        .zip(b.iter())
        .map(|(x, y)| {
            let d = x - y;
            d * d
        })
        .sum()
}

/// DataFusion UDF computing squared L2 distance between a stored vector
/// column and a query vector literal.
#[derive(Debug)]
pub struct L2DistanceUdf {
    signature: Signature,
}

impl L2DistanceUdf {
    /// Create the UDF (accepts any two arguments; validated at invoke time).
    pub fn new() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl Default for L2DistanceUdf {
    fn default() -> Self {
        Self::new()
    }
}

/// Extract one f32 vector from a list-typed scalar (SQL array literal).
fn scalar_vector(value: &ScalarValue) -> Result<Vec<f32>> {
    match value {
        ScalarValue::List(array) => row_vector(array.as_ref(), 0),
        ScalarValue::FixedSizeList(array) => row_vector(array.as_ref(), 0),
        other => Err(DataFusionError::Plan(format!(
            "{DISTANCE_FN}: query literal must be a numeric array, got {other:?}"
        ))),
    }
}

/// Extract row `i` of a list-typed array as f32, whatever the element type.
fn row_vector(array: &dyn Array, row: usize) -> Result<Vec<f32>> {
    match array.data_type() {
        DataType::FixedSizeList(_, dim) => {
            let list = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .expect("FixedSizeListArray per data_type");
            let values = list.value(row);
            f32_from_elements(&values, *dim as usize)
        }
        DataType::List(_) => {
            let list = array
                .as_any()
                .downcast_ref::<ListArray>()
                .expect("ListArray per data_type");
            let values = list.value(row);
            f32_from_elements(&values, list.value_length(row) as usize)
        }
        other => Err(DataFusionError::Plan(format!(
            "{DISTANCE_FN}: expected a list of floats, got {other}"
        ))),
    }
}

/// Convert a numeric array of either float width to `Vec<f32>`.
fn f32_from_elements(array: &ArrayRef, expect_len: usize) -> Result<Vec<f32>> {
    if let Some(a) = array.as_any().downcast_ref::<Float32Array>() {
        let out: Vec<f32> = a.values().to_vec();
        return checked_len(out, expect_len, "Float32");
    }
    if let Some(a) = array.as_any().downcast_ref::<Float64Array>() {
        let out: Vec<f32> = a.values().iter().map(|v| *v as f32).collect();
        return checked_len(out, expect_len, "Float64");
    }
    Err(DataFusionError::Plan(format!(
        "{DISTANCE_FN}: vector elements must be Float32 or Float64, got {}",
        array.data_type()
    )))
}

fn checked_len(out: Vec<f32>, expect_len: usize, src: &str) -> Result<Vec<f32>> {
    if out.len() != expect_len {
        return Err(DataFusionError::Plan(format!(
            "{DISTANCE_FN}: {src} element count {} does not match list length {expect_len}",
            out.len()
        )));
    }
    Ok(out)
}

impl ScalarUDFImpl for L2DistanceUdf {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        DISTANCE_FN
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "{DISTANCE_FN} expects 2 arguments (vector column, query literal), got {}",
                args.args.len()
            )));
        }
        let (vectors, query_cv) = (&args.args[0], &args.args[1]);
        let query: Vec<f32> = match query_cv {
            ColumnarValue::Scalar(sv) => scalar_vector(sv)?,
            ColumnarValue::Array(_) => {
                return Err(DataFusionError::Plan(format!(
                    "{DISTANCE_FN}: the query must be a scalar array literal like [1.0, 2.0]"
                )));
            }
        };
        let distances: Float64Array = match vectors {
            ColumnarValue::Array(array) => {
                let mut out = Vec::with_capacity(array.len());
                for row in 0..array.len() {
                    let v = row_vector(array.as_ref(), row)?;
                    if v.len() != query.len() {
                        return Err(DataFusionError::Plan(format!(
                            "{DISTANCE_FN}: query dim {} does not match stored dim {}",
                            query.len(),
                            v.len()
                        )));
                    }
                    out.push(squared_l2(&v, &query) as f64);
                }
                Float64Array::from(out)
            }
            ColumnarValue::Scalar(sv) => {
                let v = scalar_vector(sv)?;
                if v.len() != query.len() {
                    return Err(DataFusionError::Plan(format!(
                        "{DISTANCE_FN}: query dim {} does not match stored dim {}",
                        query.len(),
                        v.len()
                    )));
                }
                Float64Array::from(vec![squared_l2(&v, &query) as f64])
            }
        };
        Ok(ColumnarValue::Array(Arc::new(distances)))
    }
}
