use actix_web::{HttpResponse, Responder, get, web};
use duckdb::AccessMode;
use serde::Deserialize;
use std::time::Duration;

use jiff::civil::Date;

use crate::db::weather::canada_daily::*;
use crate::utils::lib_duckdb::open_with_retry;

#[get("/weather/canada/daily")]
pub async fn get_data_api(
    _user: crate::api::auth::AuthenticatedUser,
    query: web::Query<ApiQuery>,
    data: web::Data<WeatherCanadaDailyArchive>,
) -> impl Responder {
    let conn = open_with_retry(
        &data.duckdb_path,
        8,
        Duration::from_millis(25),
        AccessMode::ReadOnly,
    );
    if conn.is_err() {
        return HttpResponse::InternalServerError().body(format!(
            "Error opening DuckDB database at {}: {}",
            data.duckdb_path,
            conn.err().unwrap(),
        ));
    }
    let conn = conn.unwrap();

    let query_filter = query.to_query_filter();
    match get_data(&conn, &query_filter, query._limit) {
        Ok(records) => {
            if records.len() > 100_000 {
                HttpResponse::BadRequest()
                    .body(format!("Query returned {} records, only a max of 100,000 are allowed.  Please narrow your query.", records.len()))
            } else {
                HttpResponse::Ok().json(records)
            }
        }
        Err(e) => HttpResponse::InternalServerError().body(format!("Error querying data: {}", e)),
    }
}

#[derive(Debug, Deserialize)]
struct ApiQuery {
    pub climate_id: Option<i32>,
    pub climate_id_in: Option<String>,
    pub climate_id_gte: Option<i32>,
    pub climate_id_lte: Option<i32>,
    pub date: Option<Date>,
    pub date_in: Option<String>,
    pub date_gte: Option<Date>,
    pub date_lte: Option<Date>,
    pub _limit: Option<usize>,
}

impl ApiQuery {
    pub fn to_query_filter(&self) -> QueryFilter {
        QueryFilter {
            climate_id: self.climate_id,
            climate_id_in: self
                .climate_id_in
                .as_ref()
                .map(|s| s.split(',').map(|v| v.trim().parse().unwrap()).collect()),
            climate_id_gte: self.climate_id_gte,
            climate_id_lte: self.climate_id_lte,
            date: self.date,
            date_in: self.date_in.as_ref().map(|s| {
                s.split(',')
                    .map(|v| v.trim().parse::<Date>().unwrap())
                    .collect()
            }),
            date_gte: self.date_gte,
            date_lte: self.date_lte,
        }
    }
}

#[cfg(test)]
mod api_tests {
    use super::*;
    use crate::db::prod_db::ProdDb;
    use actix_web::{App, test, web};

    #[actix_web::test]
    async fn test_get_data_api() {
        let data = web::Data::new(ProdDb::weather_canada_daily());
        let app = test::init_service(App::new().app_data(data.clone()).service(get_data_api)).await;
        let params = QueryFilterBuilder::new().build().to_query_url();
        let uri = format!("/weather/canada/daily?{}&_limit=5", params);
        let req = test::TestRequest::get().uri(&uri).to_request();
        let resp = test::call_service(&app, req).await;
        assert!(resp.status().is_success());
        let rs: Vec<Record> = test::read_body_json(resp).await;
        assert_eq!(rs.len(), 5);
    }
}
