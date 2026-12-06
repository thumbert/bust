use std::{error::Error, path::Path};

use bust::{db::prod_db::ProdDb, interval::month::month};
use clap::Parser;
use jiff::ZonedDateTime;
use log::info;

#[derive(Parser, Debug)]
#[command(
    version,
    about,
    long_about = "Utility to download ISONE masked data."
)]
struct Args {}

fn main() -> Result<(), Box<dyn Error>> {
    let _ = Args::parse();

    env_logger::builder()
        .filter_level(log::LevelFilter::Info)
        .init();
    dotenvy::from_path(Path::new(".env/test.env")).unwrap();

    let today = ZonedDateTime::now().date();
    let month = month(today.year(), today.month()).add(-4)?;
    info!("Processing month {}", month);

    let days = month.days();
    let archive = ProdDb::isone_masked_daas_offers();
    for day in &days {
        println!("Processing {}", day);
        archive.download_file(day)?;
    }
    archive.update_duckdb(&month)?;

    Ok(())
}
