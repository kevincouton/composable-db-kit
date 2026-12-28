//! ai-vector-db CLI: insert / search / serve (stdin SQL REPL) / selftest.
//!
//! ```text
//! ai-vector-db insert --file store.arrow --count 10000 --seed 42 --dim 16
//! ai-vector-db search --file store.arrow --query "0.1,0.2,..." --k 5
//! ai-vector-db serve --file store.arrow          # SQL on stdin until EOF
//! ai-vector-db selftest --count 10000 --seed 42  # live planted-neighbor proof
//! ```

use std::io::{BufRead, Write};
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use ai_vector_db::store::{InMemoryStore, Neighbor, VectorStore};
use ai_vector_db::{observability, VectorEngine};

#[derive(Parser)]
#[command(
    name = "ai-vector-db",
    about = "Minimal vector-search DB: embeddings + payload, brute-force top-k, SQL face via DataFusion 46"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
    /// JSON log lines instead of text.
    #[arg(long, global = true)]
    json: bool,
}

#[derive(Subcommand)]
enum Command {
    /// Insert N seeded-random vectors into an IPC store file (appends if it exists).
    Insert {
        /// IPC store file.
        #[arg(long)]
        file: PathBuf,
        /// Vector dimension. Required when creating a new store; ignored otherwise.
        #[arg(long)]
        dim: Option<usize>,
        /// Number of random vectors to generate.
        #[arg(long, default_value_t = 1000)]
        count: usize,
        /// PRNG seed for reproducibility.
        #[arg(long, default_value_t = 42)]
        seed: u64,
    },
    /// Brute-force top-k search of a comma-separated query vector.
    Search {
        /// IPC store file.
        #[arg(long)]
        file: PathBuf,
        /// Query vector, e.g. "0.1,0.2,0.3".
        #[arg(long)]
        query: String,
        /// Number of neighbors.
        #[arg(long, default_value_t = 5)]
        k: usize,
    },
    /// SQL REPL on stdin against the store (read-only: MemTable takes no INSERT).
    Serve {
        /// IPC store file (omit to start empty; pass vectors only via the API).
        #[arg(long)]
        file: Option<PathBuf>,
        /// Dimension for an empty in-memory store.
        #[arg(long, default_value_t = 8)]
        dim: usize,
    },
    /// Live proof: insert N seeded-random vectors, plant k nearest neighbors,
    /// assert the search returns exactly the planted ids in order.
    Selftest {
        /// Number of random background vectors.
        #[arg(long, default_value_t = 10_000)]
        count: usize,
        /// Embedding dimension.
        #[arg(long, default_value_t = 16)]
        dim: usize,
        /// PRNG seed.
        #[arg(long, default_value_t = 42)]
        seed: u64,
        /// Number of planted neighbors (requested k).
        #[arg(long, default_value_t = 5)]
        k: usize,
    },
}

#[tokio::main]
async fn main() {
    if let Err(e) = run().await {
        eprintln!("Error: {e:#}");
        std::process::exit(1);
    }
}

async fn run() -> Result<()> {
    let cli = Cli::parse();
    observability::init_tracing(cli.json)?;
    match cli.command {
        Command::Insert {
            file,
            dim,
            count,
            seed,
        } => cmd_insert(&file, dim, count, seed).await,
        Command::Search { file, query, k } => cmd_search(&file, &query, k),
        Command::Serve { file, dim } => cmd_serve(file.as_deref(), dim).await,
        Command::Selftest {
            count,
            dim,
            seed,
            k,
        } => cmd_selftest(count, dim, seed, k).await,
    }
}

/// Generate `n` uniform [0,1) vectors from a fixed seed.
fn random_vectors(rng: &mut StdRng, n: usize, dim: usize) -> Vec<Vec<f32>> {
    (0..n)
        .map(|_| (0..dim).map(|_| rng.gen::<f32>()).collect())
        .collect()
}

fn parse_query(query: &str) -> Result<Vec<f32>> {
    let v: Vec<f32> = query
        .split(',')
        .map(|s| {
            s.trim()
                .parse::<f32>()
                .context("query element is not a float")
        })
        .collect::<Result<_>>()?;
    if v.is_empty() {
        bail!("--query must contain at least one float");
    }
    Ok(v)
}

fn print_hits(hits: &[Neighbor]) {
    println!("{:<16} {:>12}  payload", "id", "distance");
    for h in hits {
        println!(
            "{:<16} {:>12.6}  {}",
            h.id,
            h.distance,
            h.payload.as_deref().unwrap_or("NULL")
        );
    }
}

async fn cmd_insert(
    file: &std::path::Path,
    dim: Option<usize>,
    count: usize,
    seed: u64,
) -> Result<()> {
    let store = if file.exists() {
        let s = InMemoryStore::load_ipc(file)?;
        tracing::info!(dim = s.dim(), "loaded existing store");
        s
    } else {
        InMemoryStore::new(dim.context("--dim is required when the store file does not exist")?)
    };
    let dim = store.dim();
    let mut rng = StdRng::seed_from_u64(seed);
    let offset = store.len();
    let vectors = random_vectors(&mut rng, count, dim);
    let ids: Vec<String> = (0..count)
        .map(|i| format!("vec-{:06}", offset + i))
        .collect();
    let id_refs: Vec<&str> = ids.iter().map(String::as_str).collect();
    let payloads: Vec<Option<String>> = (0..count)
        .map(|i| Some(format!("{{\"seed\":{seed},\"i\":{}}}", offset + i)))
        .collect();

    let engine = VectorEngine::new(Arc::new(store), "items")?;
    engine.insert(&id_refs, &vectors, &payloads).await?;
    engine.store().save_ipc(file)?;
    tracing::info!(%count, ?file, "store saved");
    println!(
        "inserted {count} vectors (dim {dim}) into {}",
        file.display()
    );
    Ok(())
}

fn cmd_search(file: &std::path::Path, query: &str, k: usize) -> Result<()> {
    let query = parse_query(query)?;
    let store = InMemoryStore::load_ipc(file)?;
    let hits = store.top_k(&query, k)?;
    print_hits(&hits);
    Ok(())
}

async fn cmd_serve(file: Option<&std::path::Path>, dim: usize) -> Result<()> {
    let store = match file {
        Some(f) => InMemoryStore::load_ipc(f)?,
        None => InMemoryStore::new(dim),
    };
    let total = store.len();
    let engine = VectorEngine::new(Arc::new(store), "items")?;
    println!(
        "ai-vector-db SQL face over 'items' ({total} vectors, dim {}). \
         Example: SELECT id, distance(vec, [0.1, 0.2]) AS d FROM items ORDER BY d LIMIT 10",
        engine.store().dim()
    );
    let stdin = std::io::stdin();
    let mut stdout = std::io::stdout();
    print!("sql> ");
    stdout.flush()?;
    for line in stdin.lock().lines() {
        let line = line?;
        let sql = line.trim();
        if sql.is_empty() {
            print!("sql> ");
            stdout.flush()?;
            continue;
        }
        match engine.sql(sql).await {
            Ok(batches) => arrow::util::pretty::print_batches(&batches)?,
            Err(e) => eprintln!("error: {e:#}"),
        }
        print!("sql> ");
        stdout.flush()?;
    }
    println!();
    Ok(())
}

async fn cmd_selftest(count: usize, dim: usize, seed: u64, k: usize) -> Result<()> {
    if count < k {
        bail!("--count must be >= --k");
    }
    let mut rng = StdRng::seed_from_u64(seed);
    let query: Vec<f32> = (0..dim).map(|_| rng.gen::<f32>()).collect();

    // Plant k neighbors at query + (i+1)*1e-7: strictly increasing, tiny
    // distances, deterministically ordered planted-0 < planted-1 < ... .
    let mut vectors = random_vectors(&mut rng, count - k, dim);
    let mut ids: Vec<String> = (0..count - k).map(|i| format!("noise-{i:06}")).collect();
    let mut expected: Vec<String> = Vec::with_capacity(k);
    for i in 0..k {
        let jitter = (i + 1) as f32 * 1e-7;
        vectors.push(query.iter().map(|q| q + jitter).collect());
        let id = format!("planted-{i}");
        ids.push(id.clone());
        expected.push(id);
    }

    let engine = VectorEngine::in_memory(dim)?;
    let id_refs: Vec<&str> = ids.iter().map(String::as_str).collect();
    let payloads: Vec<Option<String>> = ids.iter().map(|_| None).collect();
    let inserted = engine.insert(&id_refs, &vectors, &payloads).await?;
    println!("inserted {inserted} vectors (dim {dim}, seed {seed})");

    let hits = engine.search(&query, k)?;
    println!("top-{k} for the planted query:");
    print_hits(&hits);

    let got: Vec<&str> = hits.iter().map(|h| h.id.as_str()).collect();
    if got != expected.iter().map(String::as_str).collect::<Vec<_>>() {
        bail!("top-{k} mismatch: expected {expected:?}, got {got:?}");
    }
    let max_planted = hits.last().unwrap().distance;
    println!("SELFTEST PASS: top-{k} exact match (planted max distance {max_planted:.3e})");
    Ok(())
}
