use std::{env, error::Error, fs, path::Path, process::Command};

use bust::{db::prod_db::ProdDb, interval::month::month};
use clap::Parser;
use jiff::ZonedDateTime;
use log::{error, info};

#[derive(Parser, Debug)]
#[command(
    version,
    about,
    long_about = "Utility to download ISONE monthly asset NCPC data."
)]
struct Args {}

fn main() -> Result<(), Box<dyn Error>> {
    let _ = Args::parse();

    env_logger::builder()
        .filter_level(log::LevelFilter::Info)
        .init();
    dotenvy::from_path(Path::new(".env/prod.env")).unwrap();

    let today = ZonedDateTime::now().date();
    let month = month(today.year(), today.month()).add(-4)?;
    info!("Processing month {}", month);

    let archive = ProdDb::isone_monthly_asset_ncpc();
    archive.download_file(month)?;
    archive.update_duckdb(&month)?;

    // convert DuckDB table to parquet file and move it to the public data directory
    let public_root = env::var("PUBLIC_ROOT").unwrap();
    let outdir = format!(
        "{}/docs/projects/isone_monthly_asset_ncpc/data",
        public_root
    );
    fs::create_dir_all(&outdir)?;
    let sql = format!(
        "COPY ncpc_credits TO '{}/monthly_asset_ncpc.parquet' \
         (FORMAT parquet, OVERWRITE_OR_IGNORE true);",
        outdir
    );
    info!("Convert DuckDB file to parquet...");
    let output = Command::new("duckdb")
        .arg(&archive.duckdb_path)
        .arg("-c")
        .arg(&sql)
        .output()
        .expect("Failed to invoke duckdb command");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    if output.status.success() {
        info!("{}", stdout);
    } else {
        error!("Failed to convert duckdb file {}", stderr);
    }

    Ok(())
}
