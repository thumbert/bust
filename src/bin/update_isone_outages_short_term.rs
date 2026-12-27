use std::error::Error;

use bust::{db::prod_db::ProdDb, interval::month::month};
use jiff::ZonedDateTime;

fn main() -> Result<(), Box<dyn Error>> {
    env_logger::builder()
        .filter_level(log::LevelFilter::Info)
        .init();
    let archive = ProdDb::isone_outages();

    let today = ZonedDateTime::now().date();
    let current_month = month(today.year(), today.month());
    archive.download_missing_days(current_month)?;
    let res =archive.update_duckdb(&current_month);

    match res {
        Ok(_) => log::info!(
            "Updated isone short term outages in DuckDB for month {}",
            current_month
        ),
        Err(e) => log::error!("Failed to update isone short term outages in DuckDB: {}", e),
    }
    Ok(())
}
