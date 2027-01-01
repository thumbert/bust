use actix_web::{HttpResponse, Responder, get, web};
use duckdb::AccessMode;
use serde::Deserialize;
use std::time::Duration;

use jiff::ZonedDateTime;

use crate::db::ieso::fuel_mix::*;
use crate::utils::lib_duckdb::open_with_retry;

#[get("/ieso/fuel_mix")]
pub async fn get_data_api(
    _user: crate::api::auth::AuthenticatedUser,
    query: web::Query<ApiQuery>,
    data: web::Data<IesoFuelMixArchive>,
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
            HttpResponse::Ok().json(records)
            // if records.len() > 100_000 {
            //     HttpResponse::BadRequest()
            //         .body(format!("Query returned {} records, only a max of 100,000 are allowed.  Please narrow your query.", records.len()))
            // } else {
            // }
        }
        Err(e) => HttpResponse::InternalServerError().body(format!("Error querying data: {}", e)),
    }
}

fn parse_hour_beginning(value: &str) -> Result<ZonedDateTime, jiff::Error> {
    if let Ok(value) = value.parse::<ZonedDateTime>() {
        return Ok(value);
    }

    let value = value.trim();
    if value.contains('T') {
        if value.ends_with("-05:00") {
            return ZonedDateTime::strptime("%Y-%m-%dT%H:%M:%S%:z", value);
        }
        ZonedDateTime::strptime("%Y-%m-%dT%H:%M:%S%:z", format!("{value}-05:00"))
    } else {
        ZonedDateTime::strptime(
            "%Y-%m-%d %H:%M:%S%:z",
            format!("{value}-05:00"),
        )
    }
}

#[derive(Debug, Deserialize)]
struct ApiQuery {
    pub hour_beginning: Option<String>,
    pub hour_beginning_gte: Option<String>,
    pub hour_beginning_lt: Option<String>,
    pub fuel_type: Option<FuelType>,
    pub fuel_type_in: Option<String>,
    pub _limit: Option<usize>,
}

impl ApiQuery {
    pub fn to_query_filter(&self) -> QueryFilter {
        QueryFilter {
            hour_beginning: self
                .hour_beginning
                .as_deref()
                .map(|value| parse_hour_beginning(value).unwrap()),
            hour_beginning_gte: self
                .hour_beginning_gte
                .as_deref()
                .map(|value| parse_hour_beginning(value).unwrap()),
            hour_beginning_lt: self
                .hour_beginning_lt
                .as_deref()
                .map(|value| parse_hour_beginning(value).unwrap()),
            fuel_type: self.fuel_type,
            fuel_type_in: self.fuel_type_in.as_ref().map(|s| {
                s.split(',')
                    .map(|v| v.trim().parse::<FuelType>().unwrap())
                    .collect()
            }),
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
        let data = web::Data::new(ProdDb::ieso_fuel_mix());
        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(crate::api::auth::test_config()))
                .app_data(data.clone())
                .service(get_data_api),
        )
        .await;
        let params = QueryFilterBuilder::new().build().to_query_url();
        let uri = format!("/ieso/fuel_mix?{}&_limit=5", params);
        let req = test::TestRequest::get()
            .insert_header((
                "Authorization",
                format!("Bearer {}", crate::api::auth::test_token()),
            ))
            .uri(&uri)
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert!(resp.status().is_success());
        let rs: Vec<Record> = test::read_body_json(resp).await;
        assert_eq!(rs.len(), 5);
    }

    #[actix_web::test]
    async fn test_fuel_type_filter() {
        let data = web::Data::new(ProdDb::ieso_fuel_mix());
        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(crate::api::auth::test_config()))
                .app_data(data.clone())
                .service(get_data_api),
        )
        .await;
        let params = QueryFilterBuilder::new()
            .fuel_type(FuelType::Wind)
            .build()
            .to_query_url();
        let uri = format!("/ieso/fuel_mix?{}&_limit=20", params);
        let req = test::TestRequest::get()
            .insert_header((
                "Authorization",
                format!("Bearer {}", crate::api::auth::test_token()),
            ))
            .uri(&uri)
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert!(resp.status().is_success());
        let rs: Vec<Record> = test::read_body_json(resp).await;
        assert!(!rs.is_empty());
        assert!(rs.iter().all(|row| row.fuel_type == FuelType::Wind));
    }

    #[actix_web::test]
    async fn test_fuel_type_in_filter() {
        let data = web::Data::new(ProdDb::ieso_fuel_mix());
        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(crate::api::auth::test_config()))
                .app_data(data.clone())
                .service(get_data_api),
        )
        .await;
        let params = QueryFilterBuilder::new()
            .fuel_type_in(vec![FuelType::Solar, FuelType::Wind])
            .build()
            .to_query_url();
        let uri = format!("/ieso/fuel_mix?{}&_limit=20", params);
        let req = test::TestRequest::get()
            .insert_header((
                "Authorization",
                format!("Bearer {}", crate::api::auth::test_token()),
            ))
            .uri(&uri)
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert!(resp.status().is_success());
        let rs: Vec<Record> = test::read_body_json(resp).await;
        assert!(!rs.is_empty());
        assert!(rs.iter().all(|row| {
            row.fuel_type == FuelType::Solar || row.fuel_type == FuelType::Wind
        }));
    }

    #[actix_web::test]
    async fn test_hour_beginning_filters() {
        let data = web::Data::new(ProdDb::ieso_fuel_mix());
        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(crate::api::auth::test_config()))
                .app_data(data.clone())
                .service(get_data_api),
        )
        .await;

        let uri =
            "/ieso/fuel_mix?hour_beginning=2025-01-01T00:00:00-05:00&_limit=20";
        let req = test::TestRequest::get()
            .insert_header((
                "Authorization",
                format!("Bearer {}", crate::api::auth::test_token()),
            ))
            .uri(uri)
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert!(resp.status().is_success());
        let rs: Vec<Record> = test::read_body_json(resp).await;
        assert!(!rs.is_empty());
        assert!(
            rs.iter().all(|row| {
                row.hour_beginning.strftime("%Y-%m-%d %H:%M:%S").to_string()
                    == "2025-01-01 00:00:00"
            }),
            "unexpected hour_beginning values: {:?}",
            rs.iter()
                .take(10)
                .map(|row| row.hour_beginning.to_string())
                .collect::<Vec<_>>()
        );

        let uri = "/ieso/fuel_mix?hour_beginning_gte=2025-01-01T00%3A00%3A00-05%3A00&hour_beginning_lt=2025-01-01T03%3A00%3A00-05%3A00&_limit=20";
        let req = test::TestRequest::get()
            .insert_header((
                "Authorization",
                format!("Bearer {}", crate::api::auth::test_token()),
            ))
            .uri(&uri)
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert!(resp.status().is_success());
        let rs: Vec<Record> = test::read_body_json(resp).await;
        assert_eq!(rs.len(), 18);
    }
}
