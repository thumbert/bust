// Auto-generated Rust stub for DuckDB table: fuel_mix
// Created on 2027-01-01 with Dart package reduct

use std::collections::HashMap;

use duckdb::Connection;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use flate2::Compression;
use jiff::civil::Date;
use serde::{Deserialize, Serialize};
use url::form_urlencoded;

use crate::utils::serde_helpers::*;
use convert_case::{Case, Casing};
use jiff::tz;
use jiff::{ZonedDateTime, tz::TimeZone};
use std::str::FromStr;

use log::{error, info};
use quick_xml::de::from_str;
use std::error::Error;
use std::fs::File;
use std::io::Read;
use std::path::Path;
use std::process::Command;

use crate::db::isone::lib_isoexpress::download_file;

#[derive(Clone)]
pub struct IesoFuelMixArchive {
    pub base_dir: String,
    pub duckdb_path: String,
}

impl IesoFuelMixArchive {
    /// Return the xml filename for the day
    pub fn filename(&self, year: i16) -> String {
        self.base_dir.to_owned()
            + "/Raw"
            + "/PUB_GenOutputbyFuelHourly_"
            + &year.to_string()
            + ".xml"
    }

    /// Data is published every day at 06:51, don't know timezone.
    pub fn download_file(&self, year: i16) -> Result<(), Box<dyn Error>> {
        download_file(
            format!(
                "https://reports-public.ieso.ca/public/GenOutputbyFuelHourly/{}",
                Path::new(&self.filename(year))
                    .file_name()
                    .and_then(|name| name.to_str())
                    .unwrap_or("")
            ),
            false,
            None,
            Path::new(&self.filename(year)),
            true,
        )
    }

    pub fn read_file(&self, year: i16) -> Result<Vec<Record>, Box<dyn Error>> {
        let path_gz = self.filename(year) + ".gz";
        let mut file = GzDecoder::new(File::open(path_gz)?);
        let mut buffer = String::new();
        file.read_to_string(&mut buffer)?;

        let doc: Document = from_str(&buffer)?;
        let mut rows: Vec<Record> = Vec::new();
        for dd in doc.doc_body.daily_data {
            let delivery_date: Date = dd.day.parse()?;
            for hd in dd.hourly_data {
                for ft in hd.fuel_total {
                    let fuel_type = match FuelType::from_str(&ft.fuel) {
                        Ok(fuel_type) => fuel_type,
                        Err(_) if ft.fuel == "CONTROL ACTIONS" => continue,
                        Err(error) => {
                            return Err(std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                error,
                            )
                            .into());
                        }
                    };
                    let mw = ft.energy_value.output.map(u16::try_from).transpose()?;
                    rows.push(Record {
                        hour_beginning: delivery_date
                            .at(hd.hour - 1, 0, 0, 0)
                            .to_zoned_datetime(TimeZone::fixed(tz::offset(-5)))?,
                        output_quality: ft.energy_value.output_quality,
                        fuel_type,
                        mw,
                    });
                }
            }
        }

        Ok(rows)
    }

    pub fn make_gzfile_for_year(&self, year: i16) -> Result<(), Box<dyn Error>> {
        let file_out = format!(
            "{}/year/PUB_GenOutputbyFuelHourly_{}.csv.gz",
            self.base_dir.to_owned(),
            year
        );
        let encoder = GzEncoder::new(File::create(&file_out)?, Compression::default());
        let mut wtr = csv::Writer::from_writer(encoder);
        wtr.write_record(["hour_beginning", "fuel_type", "output_quality", "mw"])?;

        let rows = self.read_file(year)?;
        for row in rows {
            wtr.write_record(&[
                row.hour_beginning
                    .strftime("%Y-%m-%dT%H:%M:%S.000")
                    .to_string(),
                row.fuel_type.to_string(),
                row.output_quality.to_string(),
                match row.mw {
                    Some(mw) => mw.to_string(),
                    None => "".into(),
                },
            ])?;
        }
        wtr.into_inner()?.finish()?;
        Ok(())
    }

    /// Upload each one year to DuckDB.
    /// Assumes the corresponding json.gz file exists.  
    ///
    pub fn update_duckdb(&self, year: i16) -> Result<(), Box<dyn Error>> {
        info!(
            "inserting hourly generation totals by fuel for IESO's area for year {} ...",
            year
        );
        let sql = format!(
            r#"
SET TimeZone = 'Etc/GMT+5';
CREATE TABLE IF NOT EXISTS fuel_mix (
    hour_beginning TIMESTAMPTZ NOT NULL,    
    fuel_type ENUM('NUCLEAR', 'GAS', 'HYDRO', 'WIND', 'SOLAR', 'BIOFUEL', 'OTHER') NOT NULL,
    output_quality INT1 NOT NULL,
    mw UINT16,
);

CREATE TEMPORARY TABLE tmp
AS
    SELECT 
        (hour_beginning || '-05:00')::TIMESTAMPTZ AS hour_beginning,
        fuel_type, output_quality, mw
    FROM read_csv('{}/year/PUB_GenOutputbyFuelHourly_{}.csv.gz',
    columns = {{
        'hour_beginning': 'VARCHAR NOT NULL',
        'fuel_type': 'ENUM(''NUCLEAR'', ''GAS'', ''HYDRO'', ''WIND'', ''SOLAR'', ''BIOFUEL'', ''OTHER'', ''CONTROL ACTIONS'') NOT NULL',
        'output_quality': 'INT1 NOT NULL',
        'mw': 'UINT16'
        }}
    )
    WHERE fuel_type != 'CONTROL ACTIONS'
;

INSERT INTO fuel_mix BY NAME
(SELECT * FROM tmp 
WHERE NOT EXISTS (
    SELECT * FROM fuel_mix d
    WHERE d.hour_beginning = tmp.hour_beginning
    AND d.fuel_type = tmp.fuel_type
    )
)
ORDER BY hour_beginning, fuel_type;
"#,
            self.base_dir, year,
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
            error!("Failed to update duckdb for month {}: {}", year, stderr);
        }

        Ok(())
    }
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
    #[serde(rename = "DeliveryYear")]
    delivery_year: String,
    #[serde(rename = "DailyData")]
    daily_data: Vec<DailyData>,
}

#[derive(Debug, Deserialize, Serialize)]
struct DailyData {
    #[serde(rename = "Day")]
    day: String,
    #[serde(rename = "HourlyData")]
    hourly_data: Vec<HourlyData>,
}

#[derive(Debug, Deserialize, Serialize)]
struct HourlyData {
    #[serde(rename = "Hour")]
    hour: i8,
    #[serde(rename = "FuelTotal")]
    fuel_total: Vec<FuelTotal>,
}

#[derive(Debug, Deserialize, Serialize)]
struct FuelTotal {
    #[serde(rename = "Fuel")]
    fuel: String,
    #[serde(rename = "EnergyValue")]
    energy_value: EnergyValue,
}

#[derive(Debug, Deserialize, Serialize)]
struct EnergyValue {
    #[serde(rename = "OutputQuality")]
    output_quality: i8,
    #[serde(rename = "Output")]
    output: Option<usize>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Record {
    #[serde(
        serialize_with = "serialize_zoned_as_offset",
        deserialize_with = "deserialize_zoned_assume_ny"
    )]
    pub hour_beginning: ZonedDateTime,
    pub fuel_type: FuelType,
    pub output_quality: i8,
    pub mw: Option<u16>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum FuelType {
    Biofuel,
    Gas,
    Hydro,
    Nuclear,
    Other,
    Solar,
    Wind,
}

impl std::str::FromStr for FuelType {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_case(Case::UpperSnake).as_str() {
            "BIOFUEL" => Ok(FuelType::Biofuel),
            "GAS" => Ok(FuelType::Gas),
            "HYDRO" => Ok(FuelType::Hydro),
            "NUCLEAR" => Ok(FuelType::Nuclear),
            "OTHER" => Ok(FuelType::Other),
            "SOLAR" => Ok(FuelType::Solar),
            "WIND" => Ok(FuelType::Wind),
            _ => Err(format!("Invalid value for FuelType: {}", s)),
        }
    }
}

impl std::fmt::Display for FuelType {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            FuelType::Biofuel => write!(f, "BIOFUEL"),
            FuelType::Gas => write!(f, "GAS"),
            FuelType::Hydro => write!(f, "HYDRO"),
            FuelType::Nuclear => write!(f, "NUCLEAR"),
            FuelType::Other => write!(f, "OTHER"),
            FuelType::Solar => write!(f, "SOLAR"),
            FuelType::Wind => write!(f, "WIND"),
        }
    }
}

impl serde::Serialize for FuelType {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let s = match self {
            FuelType::Biofuel => "BIOFUEL",
            FuelType::Gas => "GAS",
            FuelType::Hydro => "HYDRO",
            FuelType::Nuclear => "NUCLEAR",
            FuelType::Other => "OTHER",
            FuelType::Solar => "SOLAR",
            FuelType::Wind => "WIND",
        };
        serializer.serialize_str(s)
    }
}

impl<'de> serde::Deserialize<'de> for FuelType {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        FuelType::from_str(&s).map_err(serde::de::Error::custom)
    }
}

pub fn get_data(
    conn: &Connection,
    query_filter: &QueryFilter,
    limit: Option<usize>,
) -> Result<Vec<Record>, Box<dyn std::error::Error>> {
    let mut query = String::from(
        r#"
SELECT
    strftime(hour_beginning, '%Y-%m-%d %H:%M:%S') AS hour_beginning,
    fuel_type,
    output_quality,
    mw
FROM fuel_mix WHERE 1=1"#,
    );
    if let Some(hour_beginning) = &query_filter.hour_beginning {
        query.push_str(&format!(
            "
    AND hour_beginning = '{}'",
            hour_beginning.strftime("%Y-%m-%d %H:%M:%S.000")
        ));
    }
    if let Some(hour_beginning_gte) = &query_filter.hour_beginning_gte {
        query.push_str(&format!(
            "
    AND hour_beginning >= '{}'",
            hour_beginning_gte.strftime("%Y-%m-%d %H:%M:%S.000")
        ));
    }
    if let Some(hour_beginning_lt) = &query_filter.hour_beginning_lt {
        query.push_str(&format!(
            "
    AND hour_beginning < '{}'",
            hour_beginning_lt.strftime("%Y-%m-%d %H:%M:%S.000")
        ));
    }
    if let Some(fuel_type) = &query_filter.fuel_type {
        query.push_str(&format!(
            "
    AND fuel_type = '{}'",
            fuel_type
        ));
    }
    if let Some(fuel_types) = &query_filter.fuel_type_in {
        let values = fuel_types
            .iter()
            .map(|fuel_type| format!("'{}'", fuel_type))
            .collect::<Vec<_>>()
            .join(", ");
        query.push_str(&format!(
            "
    AND fuel_type IN ({})",
            values
        ));
    }
    match limit {
        Some(l) => {
            query.push_str(&format!(
                "
LIMIT {};",
                l
            ));
        }
        None => {
            query.push(';');
        }
    }

    let mut stmt = conn.prepare(&query)?;
    let rows = stmt.query_map([], |row| {
        let hour_beginning_text: String = row.get::<usize, String>(0)?;
        let hour_beginning = ZonedDateTime::strptime(
            "%Y-%m-%d %H:%M:%S%:z",
            format!("{hour_beginning_text}-05:00"),
        )
        .map_err(|error| duckdb::Error::FromSqlConversionFailure(
            0,
            duckdb::types::Type::Text,
            Box::new(error),
        ))?;
        let _n1 = match row.get_ref_unwrap(1).to_owned() {
            duckdb::types::Value::Enum(v) => v,
            v => panic!("Unexpected value type {v:?} for enum fuel_type"),
        };
        let fuel_type = FuelType::from_str(&_n1).unwrap();
        let output_quality: i8 = row.get::<usize, i8>(2)?;
        let mw: Option<u16> = row.get::<usize, Option<u16>>(3)?;
        Ok(Record {
            hour_beginning,
            fuel_type,
            output_quality,
            mw,
        })
    })?;
    let results: Vec<Record> = rows.collect::<Result<_, _>>()?;
    Ok(results)
}

#[derive(Debug, Default, Deserialize)]
pub struct QueryFilter {
    pub hour_beginning: Option<ZonedDateTime>,
    pub hour_beginning_gte: Option<ZonedDateTime>,
    pub hour_beginning_lt: Option<ZonedDateTime>,
    pub fuel_type: Option<FuelType>,
    pub fuel_type_in: Option<Vec<FuelType>>,
}

impl QueryFilter {
    pub fn to_query_url(&self) -> String {
        let mut params = HashMap::new();
        if let Some(value) = &self.hour_beginning {
            params.insert("hour_beginning", value.to_string());
        }
        if let Some(value) = &self.hour_beginning_gte {
            params.insert("hour_beginning_gte", value.to_string());
        }
        if let Some(value) = &self.hour_beginning_lt {
            params.insert("hour_beginning_lt", value.to_string());
        }
        if let Some(value) = &self.fuel_type {
            params.insert("fuel_type", value.to_string());
        }
        if let Some(value) = &self.fuel_type_in {
            let joined = value
                .iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .join(",");
            params.insert("fuel_type_in", joined);
        }
        form_urlencoded::Serializer::new(String::new())
            .extend_pairs(&params)
            .finish()
    }
}

#[derive(Default)]
pub struct QueryFilterBuilder {
    inner: QueryFilter,
}

impl QueryFilterBuilder {
    pub fn new() -> Self {
        Self {
            inner: QueryFilter::default(),
        }
    }

    pub fn build(self) -> QueryFilter {
        self.inner
    }

    pub fn hour_beginning(mut self, value: ZonedDateTime) -> Self {
        self.inner.hour_beginning = Some(value);
        self
    }

    pub fn hour_beginning_gte(mut self, value: ZonedDateTime) -> Self {
        self.inner.hour_beginning_gte = Some(value);
        self
    }

    pub fn hour_beginning_lt(mut self, value: ZonedDateTime) -> Self {
        self.inner.hour_beginning_lt = Some(value);
        self
    }

    pub fn fuel_type(mut self, value: FuelType) -> Self {
        self.inner.fuel_type = Some(value);
        self
    }

    pub fn fuel_type_in(mut self, values_in: Vec<FuelType>) -> Self {
        self.inner.fuel_type_in = Some(values_in);
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{db::prod_db::ProdDb, interval::term::Term};
    use duckdb::{AccessMode, Config, Connection};
    use std::error::Error;

    #[test]
    fn test_get_data() -> Result<(), Box<dyn Error>> {
        let config = Config::default().access_mode(AccessMode::ReadOnly)?;
        let conn = Connection::open_with_flags(ProdDb::scratch().duckdb_path, config).unwrap();
        let filter = QueryFilterBuilder::new().build();
        let xs: Vec<Record> = get_data(&conn, &filter, Some(5)).unwrap();
        conn.close().unwrap();
        assert_eq!(xs.len(), 5);
        Ok(())
    }

    #[ignore]
    #[test]
    fn update_db() -> Result<(), Box<dyn Error>> {
        let _ = env_logger::builder()
            .filter_level(log::LevelFilter::Info)
            .is_test(true)
            .try_init();
        dotenvy::from_path(Path::new(".env/test.env")).unwrap();

        let archive = ProdDb::ieso_fuel_mix();
        let term = "Cal15-Cal26".parse::<Term>().unwrap();
        for year in term.years() {
            archive.download_file(year)?;
            archive.make_gzfile_for_year(year)?;
            archive.update_duckdb(year)?;
        }
        Ok(())
    }

    #[ignore]
    #[test]
    fn read_file() -> Result<(), Box<dyn Error>> {
        let archive = ProdDb::ieso_fuel_mix();
        let rows = archive.read_file(2025)?;
        assert_eq!(
            rows[0],
            Record {
                hour_beginning: "2025-01-01T00:00:00-05:00[-05:00]".parse()?,
                fuel_type: "NUCLEAR".parse()?,
                output_quality: 0,
                mw: Some(10404),
            }
        );
        Ok(())
    }
}
