use std::{env, error::Error, fs, path::Path, process::Command};

use bust::{db::prod_db::ProdDb, interval::month::month};
use jiff::ZonedDateTime;
use log::{error, info};

fn main() -> Result<(), Box<dyn Error>> {
    env_logger::builder()
        .filter_level(log::LevelFilter::Info)
        .init();
    dotenvy::from_path(Path::new(".env/prod.env")).unwrap();
    let archive = ProdDb::isone_outages();

    let today = ZonedDateTime::now().date();
    let current_month = month(today.year(), today.month());
    archive.download_missing_days(current_month)?;
    let res = archive.update_duckdb(&current_month);

    match res {
        Ok(_) => log::info!(
            "Updated isone short term outages in DuckDB for month {}",
            current_month
        ),
        Err(e) => log::error!("Failed to update isone short term outages in DuckDB: {}", e),
    }

    // convert DuckDB table to parquet file and move it to the public data directory
    let public_root = env::var("PUBLIC_ROOT").unwrap();
    let outdir = format!("{}/docs/projects/isone_outages/data", public_root);
    fs::create_dir_all(&outdir)?;
    let sql = format!(
        "COPY outages TO '{}/outages.parquet' \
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
    let stderr = String::from_utf8_lossy(&output.stderr);
    if output.status.success() {
        info!("Wrote parquet file to {}", outdir);
    } else {
        error!("Failed to convert duckdb file {}", stderr);
    }

    Ok(())
}
