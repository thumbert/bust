use std::{error::Error, path::Path};

use bust::{db::prod_db::ProdDb, interval::term::Term};
use clap::Parser;
use jiff::ZonedDateTime;
use log::{error, info};
use std::{env, fs, process::Command};

#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct Args {
    #[arg(short, long, default_value = "prod")]
    env: String,
}

fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();

    env_logger::builder()
        .filter_level(log::LevelFilter::Info)
        .init();

    dotenvy::from_path(Path::new(format!(".env/{}.env", args.env).as_str())).unwrap();

    let today = ZonedDateTime::now().date();
    let year1 = if today.day() < 4 {
        today.year() - 2000 - 1
    } else {
        today.year() - 2000
    };
    let year2 = today.year() - 2000;

    let archive = ProdDb::ieso_generation_output_by_fuel();
    let term = format!("Cal{}-Cal{}", year1, year2)
        .parse::<Term>()
        .unwrap();
    for year in term.years() {
        archive.download_file(year)?;
        archive.make_gzfile_for_year(year)?;
        archive.update_duckdb(year)?;
    }

    // convert DuckDB table to parquet file and move it to the public data directory
    let public_root = env::var("PUBLIC_ROOT").unwrap();
    let outdir = format!("{}/docs/projects/ieso_fuel_mix/data", public_root);
    fs::create_dir_all(&outdir)?;
    let sql = format!(
        "COPY gen_by_fuel TO '{}/fuel_mix.parquet' \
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
