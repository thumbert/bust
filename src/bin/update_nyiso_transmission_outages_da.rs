use std::error::Error;

use bust::db::prod_db::ProdDb;
use bust::interval::month::Month;
use jiff::ZonedDateTime;

fn main() -> Result<(), Box<dyn Error>> {
    env_logger::builder()
        .filter_level(log::LevelFilter::Info)
        .init();

    let archive = ProdDb::nyiso_transmission_outages_da();

    let today = ZonedDateTime::now().date();
    let mut months = vec![Month::containing(ZonedDateTime::now().datetime())];
    if today.day() <= 5 {
        months.push(months[0].previous());
    }

    for month in months {
        archive.download_file(&month)?;

        let res = archive.update_duckdb(month);
        match res {
            Ok(_) => log::info!(
                "Uploaded NYISO transmission outages to DuckDB for month {}",
                month
            ),
            Err(e) => log::error!(
                "Failed to upload NYISO transmission outages to DuckDB: {}",
                e
            ),
        }
    }
    Ok(())
}
