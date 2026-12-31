// Auto-generated Rust stub for DuckDB table: outages
// Created on 2026-12-19 with Dart package reduct

use std::collections::HashMap;

use duckdb::Connection;
use log::{error, info};
use serde::{Deserialize, Serialize};
use std::error::Error;
use std::path::Path;
use std::process::Command;
use url::form_urlencoded;

use crate::utils::serde_helpers::*;
use convert_case::{Case, Casing};
use jiff::Timestamp;
use jiff::{ToSpan, civil::Date};
use jiff::{ZonedDateTime, tz::TimeZone};
use std::str::FromStr;

use crate::interval::month::Month;

#[derive(Clone)]
pub struct IsoneOutagesArchive {
    pub base_dir: String,
    pub duckdb_path: String,
}

impl IsoneOutagesArchive {
    /// Return the json filename for the day.  Does not check if the file exists.
    pub fn filename(&self, date: &Date) -> String {
        self.base_dir.to_owned()
            + "/Raw/"
            + &date.year().to_string()
            + "/outages_"
            + &date.strftime("%Y%m%d").to_string()
            + ".json"
    }

    /// Upload one month to DuckDB.
    ///  
    pub fn update_duckdb(&self, month: &Month) -> Result<(), Box<dyn Error>> {
        info!("inserting outages short term files for month {} ...", month);

        let sql = format!(
            r#"
CREATE TABLE IF NOT EXISTS outages (
    as_of DATE NOT NULL,
    application_number INT64 NOT NULL,
    company1 VARCHAR NOT NULL,
    company2 VARCHAR,
    station VARCHAR,
    equipment_type ENUM('Breaker', 'Line', 'PowerTransformer') NOT NULL,
    equipment_description VARCHAR,
    voltage INTEGER NOT NULL,
    planned_start TIMESTAMPTZ NOT NULL,
    planned_end TIMESTAMPTZ NOT NULL,
    actual_start TIMESTAMPTZ,
    actual_end TIMESTAMPTZ,
    status ENUM('Approved', 'Implemented', 'Interim Approved', 'Negotiate', 'Preliminary', 'Study', 'Submitted') NOT NULL,
    request_type VARCHAR NOT NULL,
    is_economic BOOLEAN,
    is_overrun BOOLEAN
);

CREATE TEMPORARY TABLE tmp
AS (
    SELECT DISTINCT
        strptime(regexp_extract(filename, '([0-9]{{8}})', 1), '%Y%m%d')::DATE AS as_of,
        json_extract_string(outage, '$.AppNumber')::INT64 AS application_number,
        json_extract_string(outage, '$.Company1')::VARCHAR AS company1,
        NULLIF(json_extract_string(outage, '$.Company2'), '')::VARCHAR AS company2,
        NULLIF(
            coalesce(
                json_extract_string(outage, '$.NonLineStation'),
                concat_ws(
                    ' - ',
                    json_extract_string(outage, '$.FromStation'),
                    json_extract_string(outage, '$.ToStation')
                )
            ),
            ''
        )::VARCHAR AS station,
        json_extract_string(outage, '$.EquipType')::ENUM('Breaker', 'Line', 'PowerTransformer') AS equipment_type,
        NULLIF(json_extract_string(outage, '$.EquipDesc'), '')::VARCHAR AS equipment_description,
        json_extract_string(outage, '$.Volt')::INTEGER AS voltage,
        json_extract_string(outage, '$.PlnStart')::TIMESTAMPTZ AS planned_start,
        json_extract_string(outage, '$.PlnEnd')::TIMESTAMPTZ AS planned_end,
        json_extract_string(outage, '$.ActStart')::TIMESTAMPTZ AS actual_start,
        json_extract_string(outage, '$.ActEnd')::TIMESTAMPTZ AS actual_end,
        json_extract_string(outage, '$.Status')::ENUM(
            'Approved', 'Implemented', 'Interim Approved', 'Negotiate', 'Preliminary', 'Study', 'Submitted'
        ) AS status,
        json_extract_string(outage, '$.ReqType')::VARCHAR AS request_type,
        CASE upper(trim(json_extract_string(outage, '$.EcoFlag')))
            WHEN 'Y' THEN TRUE
            WHEN 'N' THEN FALSE
        END AS is_economic,
        CASE upper(trim(json_extract_string(outage, '$.OvrFlag')))
            WHEN 'Y' THEN TRUE
            WHEN 'N' THEN FALSE
        END AS is_overrun
    FROM (
        SELECT
            filename,
            unnest(json_extract(json, '$.Outages.Outage')::JSON[]) AS outage
        FROM read_json_objects(
            '{}/Raw/{}/outages_{}*.json.gz',
            filename = true
        )
    )
);

INSERT INTO outages
(
    SELECT * FROM tmp t
    WHERE NOT EXISTS (
        SELECT * FROM outages d
        WHERE ROW(
            d.application_number,
            d.company1,
            d.company2,
            d.station,
            d.equipment_type,
            d.equipment_description,
            d.voltage,
            d.planned_start,
            d.planned_end,
            d.actual_start,
            d.actual_end,
            d.status,
            d.request_type,
            d.is_economic,
            d.is_overrun
        ) IS NOT DISTINCT FROM ROW(
            t.application_number,
            t.company1,
            t.company2,
            t.station,
            t.equipment_type,
            t.equipment_description,
            t.voltage,
            t.planned_start,
            t.planned_end,
            t.actual_start,
            t.actual_end,
            t.status,
            t.request_type,
            t.is_economic,
            t.is_overrun
        )
    )
);
"#,
            self.base_dir,
            month.start_date().year(),
            month.start_date().strftime("%Y%m"),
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
            error!("Failed to update duckdb for month {}: {}", month, stderr);
        }

        Ok(())
    }

    /// Data is usually published at xx:55 every hour of the day
    pub fn download_file(&self, date: Date) -> Result<(), Box<dyn Error>> {
        let yyyymmdd = date.strftime("%Y%m%d");
        super::lib_isoexpress::download_file(
            format!(
                "https://webservices.iso-ne.com/api/v1.1/outages/day/{}/outageType/short-term",
                yyyymmdd
            ),
            true,
            Some("application/json".to_string()),
            Path::new(&self.filename(&date)),
            true,
        )
    }

    /// Look for missing days.  Does not download current day.
    pub fn download_missing_days(&self, month: Month) -> Result<(), Box<dyn Error>> {
        let last = ZonedDateTime::now().date();
        for day in month.days() {
            if day >= last {
                // incomplete day, don't download
                continue;
            }
            let fname = format!("{}.gz", self.filename(&day));
            if !Path::new(&fname).exists() {
                info!("Working on {}", day);
                self.download_file(day)?;
                info!("  downloaded file for {}", day);
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Record {
    pub as_of: Date,
    pub application_number: i64,
    pub company1: String,
    pub company2: Option<String>,
    pub station: Option<String>,
    pub equipment_type: EquipmentType,
    pub equipment_description: Option<String>,
    pub voltage: i32,
    #[serde(
        serialize_with = "serialize_zoned_as_offset",
        deserialize_with = "deserialize_zoned_assume_ny"
    )]
    pub planned_start: ZonedDateTime,
    #[serde(
        serialize_with = "serialize_zoned_as_offset",
        deserialize_with = "deserialize_zoned_assume_ny"
    )]
    pub planned_end: ZonedDateTime,
    pub actual_start: Option<ZonedDateTime>,
    pub actual_end: Option<ZonedDateTime>,
    pub status: Status,
    pub request_type: String,
    pub is_economic: Option<bool>,
    pub is_overrun: Option<bool>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum EquipmentType {
    Breaker,
    Line,
    Powertransformer,
}

impl std::str::FromStr for EquipmentType {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_case(Case::UpperSnake).as_str() {
            "BREAKER" => Ok(EquipmentType::Breaker),
            "LINE" => Ok(EquipmentType::Line),
            "POWER_TRANSFORMER" => Ok(EquipmentType::Powertransformer),
            _ => Err(format!("Invalid value for EquipmentType: {}", s)),
        }
    }
}

impl std::fmt::Display for EquipmentType {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            EquipmentType::Breaker => write!(f, "Breaker"),
            EquipmentType::Line => write!(f, "Line"),
            EquipmentType::Powertransformer => write!(f, "PowerTransformer"),
        }
    }
}

impl serde::Serialize for EquipmentType {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let s = match self {
            EquipmentType::Breaker => "Breaker",
            EquipmentType::Line => "Line",
            EquipmentType::Powertransformer => "PowerTransformer",
        };
        serializer.serialize_str(s)
    }
}

impl<'de> serde::Deserialize<'de> for EquipmentType {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        EquipmentType::from_str(&s).map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Status {
    Approved,
    Implemented,
    InterimApproved,
    Negotiate,
    Preliminary,
    Study,
    Submitted,
}

impl std::str::FromStr for Status {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_case(Case::UpperSnake).as_str() {
            "APPROVED" => Ok(Status::Approved),
            "IMPLEMENTED" => Ok(Status::Implemented),
            "INTERIM_APPROVED" => Ok(Status::InterimApproved),
            "NEGOTIATE" => Ok(Status::Negotiate),
            "PRELIMINARY" => Ok(Status::Preliminary),
            "STUDY" => Ok(Status::Study),
            "SUBMITTED" => Ok(Status::Submitted),
            _ => Err(format!("Invalid value for Status: {}", s)),
        }
    }
}

impl std::fmt::Display for Status {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            Status::Approved => write!(f, "Approved"),
            Status::Implemented => write!(f, "Implemented"),
            Status::InterimApproved => write!(f, "Interim Approved"),
            Status::Negotiate => write!(f, "Negotiate"),
            Status::Preliminary => write!(f, "Preliminary"),
            Status::Study => write!(f, "Study"),
            Status::Submitted => write!(f, "Submitted"),
        }
    }
}

impl serde::Serialize for Status {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let s = match self {
            Status::Approved => "Approved",
            Status::Implemented => "Implemented",
            Status::InterimApproved => "Interim Approved",
            Status::Negotiate => "Negotiate",
            Status::Preliminary => "Preliminary",
            Status::Study => "Study",
            Status::Submitted => "Submitted",
        };
        serializer.serialize_str(s)
    }
}

impl<'de> serde::Deserialize<'de> for Status {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        Status::from_str(&s).map_err(serde::de::Error::custom)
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
    as_of,
    application_number,
    company1,
    company2,
    station,
    equipment_type,
    equipment_description,
    voltage,
    planned_start,
    planned_end,
    actual_start,
    actual_end,
    status,
    request_type,
    is_economic,
    is_overrun
FROM outages WHERE 1=1"#,
    );
    if let Some(station) = &query_filter.station {
        query.push_str(&format!(
            "
    AND station = '{}'",
            station
        ));
    }
    if let Some(station_like) = &query_filter.station_like {
        query.push_str(&format!(
            "
    AND station LIKE '{}'",
            station_like
        ));
    }
    if let Some(station_in) = &query_filter.station_in {
        query.push_str(&format!(
            "
    AND station IN ('{}')",
            station_in
                .iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .join("','")
        ));
    }
    if let Some(equipment_type) = &query_filter.equipment_type {
        query.push_str(&format!(
            "
    AND equipment_type = '{}'",
            equipment_type
        ));
    }
    if let Some(equipment_type_in) = &query_filter.equipment_type_in {
        query.push_str(&format!(
            "
    AND equipment_type IN ('{}')",
            equipment_type_in
                .iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .join("','")
        ));
    }
    if let Some(equipment_description) = &query_filter.equipment_description {
        query.push_str(&format!(
            "
    AND equipment_description = '{}'",
            equipment_description
        ));
    }
    if let Some(equipment_description_like) = &query_filter.equipment_description_like {
        query.push_str(&format!(
            "
    AND equipment_description LIKE '{}'",
            equipment_description_like
        ));
    }
    if let Some(equipment_description_in) = &query_filter.equipment_description_in {
        query.push_str(&format!(
            "
    AND equipment_description IN ('{}')",
            equipment_description_in
                .iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .join("','")
        ));
    }
    if let Some(planned_start) = &query_filter.planned_start {
        query.push_str(&format!(
            "
    AND planned_start = '{}'",
            planned_start.strftime("%Y-%m-%d %H:%M:%S.000%:z")
        ));
    }
    if let Some(planned_start_gte) = &query_filter.planned_start_gte {
        query.push_str(&format!(
            "
    AND planned_start >= '{}'",
            planned_start_gte.strftime("%Y-%m-%d %H:%M:%S.000%:z")
        ));
    }
    if let Some(planned_start_lt) = &query_filter.planned_start_lt {
        query.push_str(&format!(
            "
    AND planned_start < '{}'",
            planned_start_lt.strftime("%Y-%m-%d %H:%M:%S.000%:z")
        ));
    }
    if let Some(planned_end) = &query_filter.planned_end {
        query.push_str(&format!(
            "
    AND planned_end = '{}'",
            planned_end.strftime("%Y-%m-%d %H:%M:%S.000%:z")
        ));
    }
    if let Some(planned_end_gte) = &query_filter.planned_end_gte {
        query.push_str(&format!(
            "
    AND planned_end >= '{}'",
            planned_end_gte.strftime("%Y-%m-%d %H:%M:%S.000%:z")
        ));
    }
    if let Some(planned_end_lt) = &query_filter.planned_end_lt {
        query.push_str(&format!(
            "
    AND planned_end < '{}'",
            planned_end_lt.strftime("%Y-%m-%d %H:%M:%S.000%:z")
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
        let _n0 = 719528 + row.get::<usize, i32>(0)?;
        let as_of = Date::ZERO + _n0.days();
        let application_number: i64 = row.get::<usize, i64>(1)?;
        let company1: String = row.get::<usize, String>(2)?;
        let company2: Option<String> = row.get::<usize, Option<String>>(3)?;
        let station: Option<String> = row.get::<usize, Option<String>>(4)?;
        let _n5 = match row.get_ref_unwrap(5).to_owned() {
            duckdb::types::Value::Enum(v) => v,
            v => panic!("Unexpected value type {v:?} for enum equipment_type"),
        };
        let equipment_type = EquipmentType::from_str(&_n5).unwrap();
        let equipment_description: Option<String> = row.get::<usize, Option<String>>(6)?;
        let voltage: i32 = row.get::<usize, i32>(7)?;
        let _micros8: i64 = row.get::<usize, i64>(8)?;
        let planned_start = ZonedDateTime::new(
            Timestamp::from_microsecond(_micros8).unwrap(),
            TimeZone::get("America/New_York").unwrap(),
        );
        let _micros9: i64 = row.get::<usize, i64>(9)?;
        let planned_end = ZonedDateTime::new(
            Timestamp::from_microsecond(_micros9).unwrap(),
            TimeZone::get("America/New_York").unwrap(),
        );
        let _micros10: Option<i64> = row.get::<usize, Option<i64>>(10)?;
        let actual_start = _micros10.map(|micros| {
            ZonedDateTime::new(
                Timestamp::from_microsecond(micros).unwrap(),
                TimeZone::get("America/New_York").unwrap(),
            )
        });
        let _micros11: Option<i64> = row.get::<usize, Option<i64>>(11)?;
        let actual_end = _micros11.map(|micros| {
            ZonedDateTime::new(
                Timestamp::from_microsecond(micros).unwrap(),
                TimeZone::get("America/New_York").unwrap(),
            )
        });
        let _n12 = match row.get_ref_unwrap(12).to_owned() {
            duckdb::types::Value::Enum(v) => v,
            v => panic!("Unexpected value type {v:?} for enum status"),
        };
        let status = Status::from_str(&_n12).unwrap();
        let request_type: String = row.get::<usize, String>(13)?;
        let is_economic: Option<bool> = row.get::<usize, Option<bool>>(14)?;
        let is_overrun: Option<bool> = row.get::<usize, Option<bool>>(15)?;
        Ok(Record {
            as_of,
            application_number,
            company1,
            company2,
            station,
            equipment_type,
            equipment_description,
            voltage,
            planned_start,
            planned_end,
            actual_start,
            actual_end,
            status,
            request_type,
            is_economic,
            is_overrun,
        })
    })?;
    let results: Vec<Record> = rows.collect::<Result<_, _>>()?;
    Ok(results)
}

#[derive(Debug, Default, Deserialize)]
pub struct QueryFilter {
    pub station: Option<String>,
    pub station_like: Option<String>,
    pub station_in: Option<Vec<String>>,
    pub equipment_type: Option<EquipmentType>,
    pub equipment_type_in: Option<Vec<EquipmentType>>,
    pub equipment_description: Option<String>,
    pub equipment_description_like: Option<String>,
    pub equipment_description_in: Option<Vec<String>>,
    pub planned_start: Option<ZonedDateTime>,
    pub planned_start_gte: Option<ZonedDateTime>,
    pub planned_start_lt: Option<ZonedDateTime>,
    pub planned_end: Option<ZonedDateTime>,
    pub planned_end_gte: Option<ZonedDateTime>,
    pub planned_end_lt: Option<ZonedDateTime>,
}

impl QueryFilter {
    pub fn to_query_url(&self) -> String {
        let mut params = HashMap::new();
        if let Some(value) = &self.station {
            params.insert("station", value.to_string());
        }
        if let Some(value) = &self.station_like {
            params.insert("station_like", value.to_string());
        }
        if let Some(value) = &self.station_in {
            let joined = value
                .iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .join(",");
            params.insert("station_in", joined);
        }
        if let Some(value) = &self.equipment_type {
            params.insert("equipment_type", value.to_string());
        }
        if let Some(value) = &self.equipment_type_in {
            let joined = value
                .iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .join(",");
            params.insert("equipment_type_in", joined);
        }
        if let Some(value) = &self.equipment_description {
            params.insert("equipment_description", value.to_string());
        }
        if let Some(value) = &self.equipment_description_like {
            params.insert("equipment_description_like", value.to_string());
        }
        if let Some(value) = &self.equipment_description_in {
            let joined = value
                .iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .join(",");
            params.insert("equipment_description_in", joined);
        }
        if let Some(value) = &self.planned_start {
            params.insert("planned_start", value.to_string());
        }
        if let Some(value) = &self.planned_start_gte {
            params.insert("planned_start_gte", value.to_string());
        }
        if let Some(value) = &self.planned_start_lt {
            params.insert("planned_start_lt", value.to_string());
        }
        if let Some(value) = &self.planned_end {
            params.insert("planned_end", value.to_string());
        }
        if let Some(value) = &self.planned_end_gte {
            params.insert("planned_end_gte", value.to_string());
        }
        if let Some(value) = &self.planned_end_lt {
            params.insert("planned_end_lt", value.to_string());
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

    pub fn station<S: Into<String>>(mut self, value: S) -> Self {
        self.inner.station = Some(value.into());
        self
    }

    pub fn station_like(mut self, value_like: String) -> Self {
        self.inner.station_like = Some(value_like);
        self
    }

    pub fn station_in(mut self, values_in: Vec<String>) -> Self {
        self.inner.station_in = Some(values_in);
        self
    }

    pub fn equipment_type(mut self, value: EquipmentType) -> Self {
        self.inner.equipment_type = Some(value);
        self
    }

    pub fn equipment_type_in(mut self, values_in: Vec<EquipmentType>) -> Self {
        self.inner.equipment_type_in = Some(values_in);
        self
    }

    pub fn equipment_description<S: Into<String>>(mut self, value: S) -> Self {
        self.inner.equipment_description = Some(value.into());
        self
    }

    pub fn equipment_description_like(mut self, value_like: String) -> Self {
        self.inner.equipment_description_like = Some(value_like);
        self
    }

    pub fn equipment_description_in(mut self, values_in: Vec<String>) -> Self {
        self.inner.equipment_description_in = Some(values_in);
        self
    }

    pub fn planned_start(mut self, value: ZonedDateTime) -> Self {
        self.inner.planned_start = Some(value);
        self
    }

    pub fn planned_start_gte(mut self, value: ZonedDateTime) -> Self {
        self.inner.planned_start_gte = Some(value);
        self
    }

    pub fn planned_start_lt(mut self, value: ZonedDateTime) -> Self {
        self.inner.planned_start_lt = Some(value);
        self
    }

    pub fn planned_end(mut self, value: ZonedDateTime) -> Self {
        self.inner.planned_end = Some(value);
        self
    }

    pub fn planned_end_gte(mut self, value: ZonedDateTime) -> Self {
        self.inner.planned_end_gte = Some(value);
        self
    }

    pub fn planned_end_lt(mut self, value: ZonedDateTime) -> Self {
        self.inner.planned_end_lt = Some(value);
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        db::prod_db::ProdDb,
        interval::{month::month, term::Term},
    };
    use duckdb::{AccessMode, Config, Connection};
    use std::error::Error;

    #[test]
    fn test_get_data() -> Result<(), Box<dyn Error>> {
        let config = Config::default().access_mode(AccessMode::ReadOnly)?;
        let conn =
            Connection::open_with_flags(ProdDb::isone_outages().duckdb_path, config).unwrap();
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
        let archive = ProdDb::isone_outages();

        let months = month(2025, 1).up_to(month(2026, 12)).unwrap();
        for month in months {
            archive.download_missing_days(month)?;
            archive.update_duckdb(&month)?;
        }
        Ok(())
        
    }

    #[ignore]
    #[test]
    fn download_files() -> Result<(), Box<dyn Error>> {
        dotenvy::from_path(Path::new(".env/test.env")).unwrap();
        let archive = ProdDb::isone_outages();
        let term: Term = "2Nov26-30Nov26".parse().unwrap();
        for day in term.days() {
            archive.download_file(day).unwrap();
        }
        Ok(())
    }
}
