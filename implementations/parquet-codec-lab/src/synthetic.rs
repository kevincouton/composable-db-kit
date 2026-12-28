//! Synthetic datasets showing how skew and string entropy change codec payoffs.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;

use anyhow::{bail, Result};
use arrow::array::{Float64Builder, Int32Builder, Int64Builder, RecordBatch, StringBuilder};
use parquet::arrow::ArrowWriter;
use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};
use serde::{Deserialize, Serialize};

use crate::codec::Codec;
use crate::datagen::{events_schema, CATEGORIES};

/// Synthetic distribution profile for `user_id` strings and category skew.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Profile {
    /// Low-cardinality, repeated strings and timestamps quantized to whole seconds.
    Repeating,
    /// Unique-looking random 24-character strings and random microsecond-scale timestamps.
    HighEntropy,
    /// Highly skewed low-cardinality strings: most rows share a tiny pool of values.
    Skewed,
}

impl Profile {
    /// Canonical CLI and JSON name (`repeating`, `high_entropy`, `skewed`).
    pub fn slug(self) -> &'static str {
        match self {
            Self::Repeating => "repeating",
            Self::HighEntropy => "high_entropy",
            Self::Skewed => "skewed",
        }
    }

    /// Human-readable description used in benchmark reports.
    pub fn description(self) -> &'static str {
        match self {
            Self::Repeating => {
                "user_id drawn from 8 fixed long repeated phrases (skewed); category from 6 values; \
                 timestamps rounded to whole seconds"
            }
            Self::HighEntropy => {
                "user_id random 24-char alphanumeric per row; category uniform over 6 values; \
                 timestamps random over a year in milliseconds"
            }
            Self::Skewed => {
                "user_id drawn from 64-value pool with strong Zipf-like skew; category 85% cat-0; \
                 timestamps rounded to whole seconds"
            }
        }
    }
}

impl std::fmt::Display for Profile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.slug())
    }
}

impl FromStr for Profile {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "repeating" => Ok(Self::Repeating),
            "high_entropy" | "high-entropy" => Ok(Self::HighEntropy),
            "skewed" => Ok(Self::Skewed),
            other => {
                bail!("unknown profile '{other}'; expected repeating, high_entropy, or skewed")
            }
        }
    }
}

const ALPHANUM: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";

const REPEATED_PHRASES: [&str; 8] = [
    "repeat-alpha-beta-gamma-delta-epsilon-zeta-eta-theta-iota-kappa-0001-shared-block",
    "repeat-alpha-beta-gamma-delta-epsilon-zeta-eta-theta-iota-kappa-0002-shared-block",
    "repeat-alpha-beta-gamma-delta-epsilon-zeta-eta-theta-iota-kappa-0003-shared-block",
    "repeat-alpha-beta-gamma-delta-epsilon-zeta-eta-theta-iota-kappa-0004-shared-block",
    "repeat-alpha-beta-gamma-delta-epsilon-zeta-eta-theta-iota-kappa-0005-shared-block",
    "repeat-alpha-beta-gamma-delta-epsilon-zeta-eta-theta-iota-kappa-0006-shared-block",
    "repeat-alpha-beta-gamma-delta-epsilon-zeta-eta-theta-iota-kappa-0007-shared-block",
    "repeat-alpha-beta-gamma-delta-epsilon-zeta-eta-theta-iota-kappa-0008-shared-block",
];

/// Generate deterministic synthetic Parquet files with the same schema as reference events.
///
/// The columns are `id` (Int64), `ts` (Int64 epoch millis), `user_id` (Utf8),
/// `category` (Utf8), `value` (Float64), and `qty` (Int32). Rows are divided across `files`
/// files including any remainder.
pub fn generate_synthetic(
    profile: Profile,
    rows: usize,
    files: usize,
    out_dir: &Path,
    codec: Codec,
    seed: u64,
) -> Result<Vec<PathBuf>> {
    if files == 0 {
        bail!("files must be greater than zero");
    }
    if rows == 0 {
        bail!("rows must be greater than zero");
    }
    std::fs::create_dir_all(out_dir)?;
    let schema = events_schema();
    let mut rng = SmallRng::seed_from_u64(seed);
    let pool_strings = skewed_pool();
    let mut paths = Vec::with_capacity(files);
    let mut next_id = 0i64;
    let base_rows = rows / files;
    let extra_rows = rows % files;

    for f in 0..files {
        let file_rows = base_rows + usize::from(f < extra_rows);
        let path = out_dir.join(format!("events_{f:03}.parquet"));
        let file = File::create(&path)?;
        let props = codec.writer_properties(250_000);
        let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(props))?;
        let mut written = 0usize;

        while written < file_rows {
            let n = (file_rows - written).min(16_384);
            let mut id_b = Int64Builder::with_capacity(n);
            let mut ts_b = Int64Builder::with_capacity(n);
            let mut user_b = StringBuilder::new();
            let mut cat_b = StringBuilder::new();
            let mut val_b = Float64Builder::with_capacity(n);
            let mut qty_b = Int32Builder::with_capacity(n);

            for _ in 0..n {
                id_b.append_value(next_id);
                next_id += 1;

                match profile {
                    Profile::Repeating => {
                        ts_b.append_value(1_700_000_000_000 + (next_id % 86_400) * 1_000);
                        let idx =
                            (rng.gen::<f64>().powi(2) * REPEATED_PHRASES.len() as f64) as usize;
                        user_b.append_value(REPEATED_PHRASES[idx.min(REPEATED_PHRASES.len() - 1)]);
                        cat_b.append_value(CATEGORIES[rng.gen_range(0..CATEGORIES.len())]);
                        val_b.append_value((next_id % 250) as f64 * 0.5);
                        qty_b.append_value(rng.gen_range(1..=20));
                    }
                    Profile::HighEntropy => {
                        ts_b.append_value(1_700_000_000_000 + rng.gen_range(0..31_536_000_000i64));
                        let s: String = (0..24)
                            .map(|_| ALPHANUM[rng.gen_range(0..ALPHANUM.len())] as char)
                            .collect();
                        user_b.append_value(s);
                        cat_b.append_value(CATEGORIES[rng.gen_range(0..CATEGORIES.len())]);
                        val_b.append_value(rng.gen::<f64>() * 1_000_000.0);
                        qty_b.append_value(rng.gen_range(1..=1000));
                    }
                    Profile::Skewed => {
                        ts_b.append_value(1_700_000_000_000 + (next_id % 3_600) * 1_000);
                        let draw = rng.gen::<f64>().powi(4);
                        let pool_idx = ((draw * 64.0) as usize).min(63);
                        // Construct a deterministic low-cardinality member from a small pool.
                        user_b.append_value(&pool_strings[pool_idx]);
                        let cat_draw: u32 = rng.gen_range(0..100);
                        let cat_idx = if cat_draw < 85 {
                            0
                        } else {
                            1 + (cat_draw as usize % (CATEGORIES.len() - 1))
                        };
                        cat_b.append_value(CATEGORIES[cat_idx]);
                        val_b.append_value((next_id % 1000) as f64);
                        qty_b.append_value(rng.gen_range(1..=50));
                    }
                }
            }

            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(id_b.finish()),
                    Arc::new(ts_b.finish()),
                    Arc::new(user_b.finish()),
                    Arc::new(cat_b.finish()),
                    Arc::new(val_b.finish()),
                    Arc::new(qty_b.finish()),
                ],
            )?;
            writer.write(&batch)?;
            written += n;
        }
        writer.close()?;
        paths.push(path);
    }

    Ok(paths)
}

fn skewed_pool() -> Vec<String> {
    (0..64)
        .map(|i| format!("hot-user-pool-entry-{i:04}-shared-suffix"))
        .collect()
}
