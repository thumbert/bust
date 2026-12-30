use std::{error::Error, path::Path};

use bust::db::prod_db::ProdDb;
use clap::Parser;
use jiff::ZonedDateTime;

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
    let mut years: Vec<i16> = vec![];
    if today.day() < 4 {
        years.push(today.year() - 1);
    }
    years.push(today.year());

    // Get your ids from https://climate.weather.gc.ca/historical_data/search_historic_data_e.html
    let ids = vec![
        6158733, // Toronto
    ];

    for climate_id in ids {
        let archive = ProdDb::weather_canada_daily();
        for year in &years {
            archive.download_file(climate_id,*year)?;
            archive.update_duckdb(climate_id, *year)?;
        }
    }

    Ok(())
}
