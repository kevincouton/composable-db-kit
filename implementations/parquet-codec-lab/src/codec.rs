//! Parquet compression codec definitions, transcoding, and metadata verification.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use anyhow::{bail, Context, Result};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::basic::ZstdLevel;
use parquet::file::properties::WriterProperties;
use serde::{Deserialize, Serialize};

/// Compression codecs compared by the laboratory.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Codec {
    /// No Parquet page compression (`Compression::UNCOMPRESSED`).
    Uncompressed,
    /// Snappy page compression (`Compression::SNAPPY`).
    Snappy,
    /// Raw LZ4 block compression (`Compression::LZ4_RAW`), not deprecated `LZ4`.
    Lz4Raw,
    /// Zstandard level 1 (`Compression::ZSTD(ZstdLevel(1))`).
    Zstd1,
    /// Zstandard level 9 (`Compression::ZSTD(ZstdLevel(9))`).
    Zstd9,
}

/// All supported codecs in the default laboratory order.
pub const ALL_CODECS: [Codec; 5] = [
    Codec::Uncompressed,
    Codec::Snappy,
    Codec::Lz4Raw,
    Codec::Zstd1,
    Codec::Zstd9,
];

impl Codec {
    /// Canonical CLI and directory name for the codec (for example `lz4_raw`).
    pub fn slug(self) -> &'static str {
        match self {
            Self::Uncompressed => "uncompressed",
            Self::Snappy => "snappy",
            Self::Lz4Raw => "lz4_raw",
            Self::Zstd1 => "zstd1",
            Self::Zstd9 => "zstd9",
        }
    }

    /// Parquet 54 `Compression` value corresponding to this codec.
    pub fn compression(self) -> Compression {
        match self {
            Self::Uncompressed => Compression::UNCOMPRESSED,
            Self::Snappy => Compression::SNAPPY,
            Self::Lz4Raw => Compression::LZ4_RAW,
            Self::Zstd1 => {
                let level = ZstdLevel::try_new(1).expect("zstd level 1 is always valid");
                Compression::ZSTD(level)
            }
            Self::Zstd9 => {
                let level = ZstdLevel::try_new(9).expect("zstd level 9 is always valid");
                Compression::ZSTD(level)
            }
        }
    }

    /// Build writer properties with this codec and a fixed maximum row-group size.
    pub fn writer_properties(self, max_row_group_size: usize) -> WriterProperties {
        WriterProperties::builder()
            .set_compression(self.compression())
            .set_max_row_group_size(max_row_group_size)
            .build()
    }
}

impl std::fmt::Display for Codec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.slug())
    }
}

impl FromStr for Codec {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "uncompressed" | "none" => Ok(Self::Uncompressed),
            "snappy" => Ok(Self::Snappy),
            "lz4_raw" | "lz4-raw" => Ok(Self::Lz4Raw),
            "zstd1" | "zstd-1" => Ok(Self::Zstd1),
            "zstd9" | "zstd-9" => Ok(Self::Zstd9),
            other => bail!(
                "unknown codec '{other}'; expected uncompressed, snappy, lz4_raw, zstd1, or zstd9"
            ),
        }
    }
}

/// Result of transcoding a set of input Parquet files into one codec directory.
#[derive(Clone, Debug)]
pub struct TranscodeSummary {
    /// Number of Parquet files written.
    pub files_written: usize,
    /// Total rows written across all files.
    pub rows_written: u64,
    /// Paths of the written Parquet files.
    pub paths: Vec<PathBuf>,
}

/// Recursively collect `.parquet` files under a directory, sorted by path for determinism.
pub fn list_parquet_files(path: &Path) -> Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    collect_parquet_files(path, &mut out)?;
    out.sort();
    if out.is_empty() {
        bail!("no .parquet files found under {}", path.display());
    }
    Ok(out)
}

fn collect_parquet_files(path: &Path, out: &mut Vec<PathBuf>) -> Result<()> {
    let meta =
        std::fs::metadata(path).with_context(|| format!("stat input path {}", path.display()))?;
    if meta.is_file() {
        if path
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("parquet"))
        {
            out.push(path.to_path_buf());
        }
        return Ok(());
    }
    for entry in std::fs::read_dir(path)? {
        let entry = entry?;
        let child = entry.path();
        if child.is_dir() {
            collect_parquet_files(&child, out)?;
        } else if child
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("parquet"))
        {
            out.push(child);
        }
    }
    Ok(())
}

/// Sum the on-disk sizes of all Parquet files under `dir`.
pub fn parquet_directory_bytes(dir: &Path) -> Result<u64> {
    let files = list_parquet_files(dir)?;
    let mut total = 0u64;
    for file in files {
        total += std::fs::metadata(&file)?.len();
    }
    Ok(total)
}

/// Sum uncompressed column-chunk payload bytes reported by Parquet metadata.
///
/// This excludes page headers and footer overhead; `parquet_directory_bytes` is the
/// denominator/numerator used for headline file-size ratios.
pub fn uncompressed_column_bytes(files: &[PathBuf]) -> Result<u64> {
    let mut total = 0u64;
    for file in files {
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(file)?)?;
        let metadata = reader.metadata();
        for rg in metadata.row_groups() {
            for col in 0..rg.num_columns() {
                total += rg.column(col).uncompressed_size().max(0) as u64;
            }
        }
    }
    Ok(total)
}

/// Verify every column chunk in every Parquet file under `dir` uses `expected`'s codec family.
///
/// Parquet metadata does not persist the compression level (both `zstd1` and `zstd9` read back
/// as `ZSTD` with default level 1 in metadata); the level is a write-time setting.
pub fn verify_dataset_codec(dir: &Path, expected: Codec) -> Result<usize> {
    let files = list_parquet_files(dir)?;
    for file in &files {
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(file)?)?;
        let metadata = reader.metadata();
        for rg in metadata.row_groups() {
            for col in 0..rg.num_columns() {
                let actual = rg.column(col).compression();
                // Parquet's Thrift metadata stores the codec enum (e.g. ZSTD), NOT the level:
                // zstd9 pages read back from metadata as ZSTD(ZstdLevel(1)). Compare codec family.
                if std::mem::discriminant(&actual)
                    != std::mem::discriminant(&expected.compression())
                {
                    bail!(
                        "file {} column {} has codec family {:?}, expected family {:?}",
                        file.display(),
                        col,
                        actual,
                        expected.compression()
                    );
                }
            }
        }
    }
    Ok(files.len())
}

/// Transcode all Parquet files in `input_dir` into `output_dir` using `codec`.
///
/// Each input file maps to an output file with the same file name so file count and row-group
/// layout remain comparable. When `max_rows` is set, reading stops after that many rows across
/// the sorted input files, producing a prefix subset of the dataset.
pub fn transcode_dataset(
    input_dir: &Path,
    output_dir: &Path,
    codec: Codec,
    max_rows: Option<usize>,
    batch_size: usize,
    max_row_group_size: usize,
) -> Result<TranscodeSummary> {
    let input_files = list_parquet_files(input_dir)?;
    std::fs::create_dir_all(output_dir)
        .with_context(|| format!("creating {}", output_dir.display()))?;
    let props = codec.writer_properties(max_row_group_size);

    let mut remaining = max_rows.unwrap_or(usize::MAX);
    let mut rows_written = 0u64;
    let mut paths = Vec::new();

    for input_file in &input_files {
        if remaining == 0 {
            break;
        }
        let name = input_file
            .file_name()
            .context("input parquet file has no file name")?;
        let output_file = output_dir.join(name);
        let file =
            File::open(input_file).with_context(|| format!("opening {}", input_file.display()))?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)
            .with_context(|| format!("opening parquet reader for {}", input_file.display()))?
            .with_batch_size(batch_size);
        let schema: SchemaRef = builder.schema().clone();
        let reader = builder.build()?;
        let out_file = File::create(&output_file)
            .with_context(|| format!("creating {}", output_file.display()))?;
        let mut writer = ArrowWriter::try_new(out_file, schema, Some(props.clone()))?;
        let mut file_rows = 0u64;

        for batch in reader {
            if remaining == 0 {
                break;
            }
            let batch: RecordBatch = batch?;
            let n = batch.num_rows();
            if n == 0 {
                continue;
            }
            if n > remaining {
                writer.write(&batch.slice(0, remaining))?;
                file_rows += remaining as u64;
                remaining = 0;
                break;
            }
            writer.write(&batch)?;
            file_rows += n as u64;
            remaining -= n;
        }
        writer.close()?;
        rows_written += file_rows;
        paths.push(output_file);
    }

    Ok(TranscodeSummary {
        files_written: paths.len(),
        rows_written,
        paths,
    })
}
