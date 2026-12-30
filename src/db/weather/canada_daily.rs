// Auto-generated Rust stub for DuckDB table: daily_data
// Created on 2026-12-29 with Dart package reduct

use std::{collections::HashMap, error::Error, path::Path, process::Command};

use duckdb::Connection;
use log::{error, info};
use serde::{Deserialize, Serialize};
use url::form_urlencoded;

use jiff::{ToSpan, civil::Date};
use rust_decimal::Decimal;

use crate::db::isone::lib_isoexpress::download_file;

// pub trait WeatherCanadaDailyDbProvider: Send + Sync {
//     fn duckdb_path(&self, climate_id: i32) -> String;
// }

#[derive(Clone)]
pub struct WeatherCanadaDailyArchive {
    // pub climate_id: i32,
    pub base_dir: String,
    pub duckdb_path: String,
}

impl WeatherCanadaDailyArchive {
    /// Return the csv file for the year.  daily_6158733_2010.csv.gz
    pub fn filename(&self, climate_id: i32, year: i16) -> String {
        self.base_dir.to_owned()
            + "/daily_"
            + &climate_id.to_string()
            + "_"
            + &year.to_string()
            + ".csv"
    }

    /// Upload one year of datato DuckDB.
    ///  
    pub fn update_duckdb(&self, climate_id: i32, year: i16) -> Result<(), Box<dyn Error>> {
        info!("inserting data for {}, year {} ...", climate_id, year);

        let sql = format!(
            r#"
CREATE TABLE IF NOT EXISTS daily_data (
    climate_id INTEGER NOT NULL,
    date DATE NOT NULL,
    tmax DECIMAL(5,2),
    tmin DECIMAL(5,2),
    total_rain DECIMAL(5,2),
    total_snow  DECIMAL(5,2),
    total_precip DECIMAL(5,2),
    snow_on_ground DECIMAL(5,2),
    speed_of_max_gust DECIMAL(5,2),
);

CREATE TEMPORARY TABLE tmp AS (
    SELECT 
      "Climate ID"::INTEGER AS climate_id,
      "Date/Time"::DATE AS date,
      "Max Temp (°C)"::DECIMAL(5,2) AS tmax_c,
      "Min Temp (°C)"::DECIMAL(5,2) AS tmin_c,
      "Total Rain (mm)"::DECIMAL(5,2) AS total_rain_mm,
      "Total Snow (cm)"::DECIMAL(5,2) AS total_snow  ,
      "Total Precip (mm)"::DECIMAL(5,2) AS total_precip_mm,
      "Snow on Grnd (cm)"::DECIMAL(5,2) AS snow_on_ground  ,
      (
        regexp_extract(
          "Spd of Max Gust (km/h)",
          '[-+]?[0-9]+(?:\.[0-9]+)?'
        )
      )::DECIMAL(5,2) AS speed_of_max_gust 
    FROM
        -- timeframe=2 returns the full year; Month and Day are required anchors.
        read_csv(
          '{}.gz',
          all_varchar = true
        )
);

INSERT INTO daily_data (
    SELECT * FROM tmp
    WHERE NOT EXISTS 
    (
        SELECT 1 FROM daily_data AS a
        WHERE a.climate_id = tmp.climate_id
        AND a.date = tmp.date
    )
);
"#,
            self.filename(climate_id, year),
        );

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
            error!(
                "Failed to update duckdb for {}, year {}: {}",
                climate_id, year, stderr
            );
        }

        Ok(())
    }

    /// 'https://climate.weather.gc.ca/climate_data/bulk_data_e.html?format=csv&climate_id=6158733&Year=2011&Month=1&Day=1&timeframe=2&submit=Download+Data'
    pub fn download_file(&self, climate_id: i32, year: i16) -> Result<(), Box<dyn Error>> {
        download_file(
            format!(
                "https://climate.weather.gc.ca/climate_data/bulk_data_e.html?format=csv&climate_id={}&Year={}&Month=1&Day=1&timeframe=2&submit=Download+Data",
                climate_id, year
            ),
            false,
            None,
            Path::new(&self.filename(climate_id, year)),
            true,
        )
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Record {
    pub climate_id: i32,
    pub date: Date,
    #[serde(with = "rust_decimal::serde::float_option")]
    pub tmax: Option<Decimal>,
    #[serde(with = "rust_decimal::serde::float_option")]
    pub tmin: Option<Decimal>,
    #[serde(with = "rust_decimal::serde::float_option")]
    pub total_rain: Option<Decimal>,
    #[serde(with = "rust_decimal::serde::float_option")]
    pub total_snow: Option<Decimal>,
    #[serde(with = "rust_decimal::serde::float_option")]
    pub total_precip: Option<Decimal>,
    #[serde(with = "rust_decimal::serde::float_option")]
    pub snow_on_ground: Option<Decimal>,
    #[serde(with = "rust_decimal::serde::float_option")]
    pub speed_of_max_gust: Option<Decimal>,
}

pub fn get_data(
    conn: &Connection,
    query_filter: &QueryFilter,
    limit: Option<usize>,
) -> Result<Vec<Record>, Box<dyn std::error::Error>> {
    let mut query = String::from(
        r#"
SELECT
    climate_id,
    date,
    tmax,
    tmin,
    total_rain,
    total_snow,
    total_precip,
    snow_on_ground,
    speed_of_max_gust
FROM daily_data WHERE 1=1"#,
    );
    if let Some(climate_id) = &query_filter.climate_id {
        query.push_str(&format!(
            "
    AND climate_id = {}",
            climate_id
        ));
    }
    if let Some(climate_id_in) = &query_filter.climate_id_in {
        query.push_str(&format!(
            "
    AND climate_id IN ({})",
            climate_id_in
                .iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .join(",")
        ));
    }
    if let Some(climate_id_gte) = &query_filter.climate_id_gte {
        query.push_str(&format!(
            "
    AND climate_id >= {}",
            climate_id_gte
        ));
    }
    if let Some(climate_id_lte) = &query_filter.climate_id_lte {
        query.push_str(&format!(
            "
    AND climate_id <= {}",
            climate_id_lte
        ));
    }
    if let Some(date) = &query_filter.date {
        query.push_str(&format!(
            "
    AND date = '{}'",
            date
        ));
    }
    if let Some(date_in) = &query_filter.date_in {
        query.push_str(&format!(
            "
    AND date IN ('{}')",
            date_in
                .iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .join("','")
        ));
    }
    if let Some(date_gte) = &query_filter.date_gte {
        query.push_str(&format!(
            "
    AND date >= '{}'",
            date_gte
        ));
    }
    if let Some(date_lte) = &query_filter.date_lte {
        query.push_str(&format!(
            "
    AND date <= '{}'",
            date_lte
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
        let climate_id: i32 = row.get::<usize, i32>(0)?;
        let _n1 = 719528 + row.get::<usize, i32>(1)?;
        let date = Date::ZERO + _n1.days();
        let tmax: Option<Decimal> = row.get::<usize, Option<Decimal>>(2)?;
        let tmin: Option<Decimal> = row.get::<usize, Option<Decimal>>(3)?;
        let total_rain: Option<Decimal> = row.get::<usize, Option<Decimal>>(4)?;
        let total_snow: Option<Decimal> = row.get::<usize, Option<Decimal>>(5)?;
        let total_precip: Option<Decimal> = row.get::<usize, Option<Decimal>>(6)?;
        let snow_on_ground: Option<Decimal> = row.get::<usize, Option<Decimal>>(7)?;
        let speed_of_max_gust: Option<Decimal> = row.get::<usize, Option<Decimal>>(8)?;
        Ok(Record {
            climate_id,
            date,
            tmax,
            tmin,
            total_rain,
            total_snow,
            total_precip,
            snow_on_ground,
            speed_of_max_gust,
        })
    })?;
    let results: Vec<Record> = rows.collect::<Result<_, _>>()?;
    Ok(results)
}

#[derive(Debug, Default, Deserialize)]
pub struct QueryFilter {
    pub climate_id: Option<i32>,
    pub climate_id_in: Option<Vec<i32>>,
    pub climate_id_gte: Option<i32>,
    pub climate_id_lte: Option<i32>,
    pub date: Option<Date>,
    pub date_in: Option<Vec<Date>>,
    pub date_gte: Option<Date>,
    pub date_lte: Option<Date>,
}

impl QueryFilter {
    pub fn to_query_url(&self) -> String {
        let mut params = HashMap::new();
        if let Some(value) = &self.climate_id {
            params.insert("climate_id", value.to_string());
        }
        if let Some(value) = &self.climate_id_in {
            let joined = value
                .iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .join(",");
            params.insert("climate_id_in", joined);
        }
        if let Some(value) = &self.climate_id_gte {
            params.insert("climate_id_gte", value.to_string());
        }
        if let Some(value) = &self.climate_id_lte {
            params.insert("climate_id_lte", value.to_string());
        }
        if let Some(value) = &self.date {
            params.insert("date", value.to_string());
        }
        if let Some(value) = &self.date_in {
            let joined = value
                .iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .join(",");
            params.insert("date_in", joined);
        }
        if let Some(value) = &self.date_gte {
            params.insert("date_gte", value.to_string());
        }
        if let Some(value) = &self.date_lte {
            params.insert("date_lte", value.to_string());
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

    pub fn climate_id(mut self, value: i32) -> Self {
        self.inner.climate_id = Some(value);
        self
    }

    pub fn climate_id_in(mut self, values_in: Vec<i32>) -> Self {
        self.inner.climate_id_in = Some(values_in);
        self
    }

    pub fn climate_id_gte(mut self, value: i32) -> Self {
        self.inner.climate_id_gte = Some(value);
        self
    }

    pub fn climate_id_lte(mut self, value: i32) -> Self {
        self.inner.climate_id_lte = Some(value);
        self
    }

    pub fn date(mut self, value: Date) -> Self {
        self.inner.date = Some(value);
        self
    }

    pub fn date_in(mut self, values_in: Vec<Date>) -> Self {
        self.inner.date_in = Some(values_in);
        self
    }

    pub fn date_gte(mut self, value: Date) -> Self {
        self.inner.date_gte = Some(value);
        self
    }

    pub fn date_lte(mut self, value: Date) -> Self {
        self.inner.date_lte = Some(value);
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::prod_db::ProdDb;
    use duckdb::{AccessMode, Config, Connection};
    use std::error::Error;

    #[ignore]
    #[test]
    fn update_db() -> Result<(), Box<dyn Error>> {
        let _ = env_logger::builder()
            .filter_level(log::LevelFilter::Info)
            .is_test(true)
            .try_init();
        dotenvy::from_path(Path::new(".env/test.env")).unwrap();
        let archive = ProdDb::weather_canada_daily();

        let years = 2010..=2010;
        for year in years {
            // archive.download_file(year)?;
            archive.update_duckdb(6158733, year)?;
        }
        Ok(())
    }

    #[test]
    fn test_get_data() -> Result<(), Box<dyn Error>> {
        let config = Config::default().access_mode(AccessMode::ReadOnly)?;
        let conn =
            Connection::open_with_flags(ProdDb::weather_canada_daily().duckdb_path, config)
                .unwrap();
        let filter = QueryFilterBuilder::new().build();
        let xs: Vec<Record> = get_data(&conn, &filter, Some(5)).unwrap();
        conn.close().unwrap();
        assert_eq!(xs.len(), 5);
        Ok(())
    }
}
