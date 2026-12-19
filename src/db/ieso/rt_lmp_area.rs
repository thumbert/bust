use flate2::read::GzDecoder;
use jiff::tz::{self, TimeZone};
use jiff::{ZonedDateTime, civil::*};
use log::{error, info};
use quick_xml::de::from_str;
use rust_decimal::Decimal;
use std::error::Error;
use std::fs::File;
use std::io::Read;
use std::path::Path;
use std::process::Command;
use std::str::FromStr;

use crate::db::isone::lib_isoexpress::download_file;
use crate::elec::iso::IESO;
use crate::interval::hour_tz::HourTz;
use crate::interval::interval_base::{DateExt, IntervalTzLike};
use crate::interval::month::Month;
use serde::{Deserialize, Serialize};

#[derive(Clone)]
pub struct IesoRtLmpAreaArchive {
    pub base_dir: String,
    pub duckdb_path: String,
}

impl IesoRtLmpAreaArchive {
    pub fn get_missing_days() -> Vec<Date> {
        vec![date(2025, 6, 1), date(2025, 6, 2)]
    }

    /// Return the XML filename using the delivery date and hour ending (01-24).
    pub fn filename(&self, hour: &HourTz) -> String {
        let start = hour.start();
        format!(
            "{}/Raw/{}/PUB_RealtimeOntarioZonalPrice_{}{:02}.xml",
            self.base_dir,
            start.strftime("%Y-%m"),
            start.strftime("%Y%m%d"),
            start.hour() + 1,
        )
    }

    /// 5min data.  
    pub fn download_file(&self, hour: &HourTz) -> Result<(), Box<dyn Error>> {
        download_file(
            format!(
                "https://reports-public.ieso.ca/public/RealtimeOntarioZonalPrice/{}",
                Path::new(&self.filename(hour))
                    .file_name()
                    .and_then(|name| name.to_str())
                    .unwrap_or("")
            ),
            false,
            None,
            Path::new(&self.filename(hour)),
            true,
        )
    }

    /// Aggregate all the daily files into one monthly file for convenience.
    /// Be strict about missing days and error out.
    ///
    /// File is ready to be uploaded into database.
    ///
    pub fn make_gzfile_for_month(&self, month: &Month) -> Result<(), Box<dyn Error>> {
        let file_out = format!(
            "{}/month/area_rt_prices_{}.csv",
            self.base_dir.to_owned(),
            month
        );
        let mut wtr = csv::Writer::from_path(&file_out)?;
        wtr.write_record(["interval_beginning", "lmp", "mcc", "mcl"])?;

        let mut last = ZonedDateTime::now().date();
        if ZonedDateTime::now().hour() > 13 {
            last = last.tomorrow().unwrap();
        }
        for day in month.days() {
            if day > last {
                continue;
            }
            let date_tz = day.to_zoned_date(IESO.tz.clone());
            for hour in date_tz.hours() {
                let rows = self.read_file(&hour)?;
                for row in rows {
                    let _ = wtr.write_record(&[
                        row.begin_hour
                            .strftime("%Y-%m-%dT%H:%M:%S.000%:z")
                            .to_string(),
                        row.lmp.to_string(),
                        row.mcc.to_string(),
                        row.mcl.to_string(),
                    ]);
                }
            }
        }
        wtr.flush()?;

        // gzip it
        Command::new("gzip")
            .args(["-f", &file_out])
            .current_dir(format!("{}/month", self.base_dir))
            .spawn()
            .unwrap()
            .wait()
            .expect("gzip failed");
        Ok(())
    }

    pub fn read_file(&self, hour: &HourTz) -> Result<Vec<Row>, Box<dyn Error>> {
        let path_gz = self.filename(hour) + ".gz";
        let mut file = GzDecoder::new(File::open(path_gz)?);
        let mut buffer = String::new();
        file.read_to_string(&mut buffer)?;

        parse_xml(&buffer)
    }

    /// Upload each individual day to DuckDB.
    /// Assumes a json.gz file exists.  Skips the day if it doesn't exist.
    /// This method only works well for a few day.  For a lot of days, don't loop over days.
    /// Consider using DuckDB directly by globbing the file names.
    ///  
    pub fn update_duckdb(&self, month: &Month) -> Result<(), Box<dyn Error>> {
        info!(
            "inserting RT LMP hourly prices for IESO's area for month {} ...",
            month
        );
        let sql = format!(
            r#"
CREATE TABLE IF NOT EXISTS rt_lmp (
    location_type ENUM('AREA', 'HUB', 'NODE') NOT NULL,
    location_name VARCHAR NOT NULL,
    hour_beginning TIMESTAMPTZ NOT NULL,
    lmp DECIMAL(9,4) NOT NULL,
    mcc DECIMAL(9,4) NOT NULL,
    mcl DECIMAL(9,4) NOT NULL,
);

CREATE TEMPORARY TABLE tmp_z
AS
    SELECT 
        'AREA' AS location_type,
        'ONTARIO' AS location_name,
        hour_beginning, lmp, mcc, mcl
    FROM read_csv('{}/month/area_rt_prices_{}.csv.gz', 
    columns = {{
        'hour_beginning': "TIMESTAMPTZ NOT NULL",
        'lmp': "DECIMAL(9,4) NOT NULL",
        'mcc': "DECIMAL(9,4) NOT NULL",
        'mcl': "DECIMAL(9,4) NOT NULL"
        }}
    )
;

INSERT INTO rt_lmp BY NAME
(SELECT * FROM tmp_z 
WHERE NOT EXISTS (
    SELECT * FROM rt_lmp d
    WHERE d.hour_beginning = tmp_z.hour_beginning
    AND d.location_name = tmp_z.location_name
    )
)
ORDER BY hour_beginning, location_name;
"#,
            self.base_dir,
            month.start_date().strftime("%Y-%m"),
        );
        // println!("{}", sql);

        let output = Command::new("duckdb")
            .arg("-c")
            .arg(&sql)
            .arg(&self.duckdb_path)
            .output()
            .expect("Failed to invoke duckdb command");

        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        if output.status.success() {
            info!("{}", stdout);
            info!("done");
        } else {
            error!("Failed to update duckdb for month {}: {}", month, stderr);
        }

        Ok(())
    }
}

fn parse_xml(buffer: &str) -> Result<Vec<Row>, Box<dyn Error>> {
    let doc: Document = from_str(buffer)?;
    let delivery_date: Date = doc.doc_body.delivery_date.parse()?;
    let delivery_hour = doc.doc_body.delivery_hour;
    if !(1..=24).contains(&delivery_hour) {
        return Err(format!("invalid delivery hour: {delivery_hour}").into());
    }
    doc.doc_body
        .zonal_prices
        .into_iter()
        .map(|price| {
            if !(1..=12).contains(&price.interval) {
                return Err(format!("invalid interval: {}", price.interval).into());
            }
            let begin_hour = delivery_date
                .at(delivery_hour - 1, (price.interval - 1) * 5, 0, 0)
                .to_zoned_datetime(TimeZone::fixed(tz::offset(-5)))?;
            Ok(Row {
                begin_hour,
                lmp: Decimal::from_str(&price.lmp)?,
                mcc: Decimal::from_str(&price.mcc)?,
                mcl: Decimal::from_str(&price.mcl)?,
            })
        })
        .collect()
}

#[derive(Debug, Deserialize, Serialize)]
struct Document {
    #[serde(rename = "DocHeader")]
    doc_header: DocHeader,
    #[serde(rename = "DocBody")]
    doc_body: DocBody,
}

#[derive(Debug, Deserialize, Serialize)]
struct DocHeader {
    #[serde(rename = "DocTitle")]
    doc_title: String,
    #[serde(rename = "DocRevision")]
    doc_revision: String,
    #[serde(rename = "DocConfidentiality")]
    doc_confidentiality: DocConfidentiality,
    #[serde(rename = "CreatedAt")]
    created_at: String,
}

#[derive(Debug, Deserialize, Serialize)]
struct DocConfidentiality {
    #[serde(rename = "DocConfClass")]
    doc_conf_class: String,
}

#[derive(Debug, Deserialize, Serialize)]
struct DocBody {
    #[serde(rename = "DeliveryDate")]
    delivery_date: String,
    #[serde(rename = "DeliveryHour")]
    delivery_hour: i8,
    #[serde(rename = "ZonalPrice")]
    zonal_prices: Vec<ZonalPrice>,
}

#[derive(Debug, Deserialize, Serialize)]
struct ZonalPrice {
    #[serde(rename = "Interval")]
    interval: i8,
    #[serde(rename = "LmpCap")]
    lmp: String,
    #[serde(rename = "LossPriceCap")]
    mcl: String,
    #[serde(rename = "CongPriceCap")]
    mcc: String,
    #[serde(rename = "Flag")]
    flag: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Row {
    /// Beginning of the five-minute interval, in IESO standard time.
    pub begin_hour: ZonedDateTime,
    pub lmp: Decimal,
    pub mcc: Decimal,
    pub mcl: Decimal,
}

#[cfg(test)]
mod tests {

    use jiff::civil::date;
    use rust_decimal_macros::dec;
    use std::{error::Error, path::Path};

    use crate::{
        db::prod_db::ProdDb,
        elec::iso::IESO,
        interval::{hour_tz::HourTz, interval_base::DateExt, month::month, term::Term},
    };

    #[ignore]
    #[test]
    fn update_db() -> Result<(), Box<dyn Error>> {
        let _ = env_logger::builder()
            .filter_level(log::LevelFilter::Info)
            .is_test(true)
            .try_init();
        dotenvy::from_path(Path::new(".env/test.env")).unwrap();

        let archive = ProdDb::ieso_rtlmp_area();
        let term = "Jun25-Aug25".parse::<Term>()?;
        let months = term.months();
        for month in months {
            // archive.make_gzfile_for_month(&month)?;
            archive.update_duckdb(&month)?;
        }
        Ok(())
    }

    #[ignore]
    #[test]
    fn read_file() -> Result<(), Box<dyn Error>> {
        dotenvy::from_path(Path::new(".env/test.env")).unwrap();
        let archive = ProdDb::ieso_rtlmp_area();
        let hour =
            &HourTz::containing(&date(2026, 9, 1).to_zoned_datetime(IESO.tz.clone()).unwrap());
        let rows = archive.read_file(hour)?;
        println!("Rows: {:?}", rows);
        assert_eq!(rows.len(), 12);
        assert_eq!(rows[0].lmp, dec!(43.82));
        Ok(())
    }

    #[ignore]
    #[test]
    fn download_file() -> Result<(), Box<dyn Error>> {
        dotenvy::from_path(Path::new(".env/test.env")).unwrap();
        let archive = ProdDb::ieso_rtlmp_area();
        let term = "Oct26".parse::<Term>().unwrap();
        for day in term.days() {
            let hours = day.to_zoned_date(IESO.tz.clone()).hours();
            for hour in hours.iter() {
                archive.download_file(hour)?;
            }
        }
        Ok(())
    }

    #[ignore]
    #[test]
    fn make_monthly_file() -> Result<(), Box<dyn Error>> {
        dotenvy::from_path(Path::new(".env/test.env")).unwrap();
        let archive = ProdDb::ieso_rtlmp_area();
        let m = month(2025, 8);
        archive.make_gzfile_for_month(&m)?;
        Ok(())
    }

    #[test]
    fn filename_uses_hour_ending_on_delivery_date() {
        let archive = super::IesoRtLmpAreaArchive {
            base_dir: "/archive".to_string(),
            duckdb_path: String::new(),
        };
        let hours = date(2025, 12, 31).to_zoned_date(IESO.tz.clone()).hours();
        assert_eq!(
            archive.filename(&hours[0]),
            "/archive/Raw/2025-12/PUB_RealtimeOntarioZonalPrice_2025123101.xml"
        );
        assert_eq!(
            archive.filename(&hours[9]),
            "/archive/Raw/2025-12/PUB_RealtimeOntarioZonalPrice_2025123110.xml"
        );
        assert_eq!(
            archive.filename(&hours[23]),
            "/archive/Raw/2025-12/PUB_RealtimeOntarioZonalPrice_2025123124.xml"
        );
        assert_eq!(
            archive.filename(&hours[23].next()),
            "/archive/Raw/2026-01/PUB_RealtimeOntarioZonalPrice_2026010101.xml"
        );
    }
}
