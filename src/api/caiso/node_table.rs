use std::time::Duration;

use duckdb::{AccessMode, Connection, Result};
use serde::{Deserialize, Serialize};

use jiff::ZonedDateTime;

use crate::{
    api::auth::AuthenticatedUser, db::caiso::dalmp_archive::CaisoDaLmpArchive,
    utils::lib_duckdb::open_with_retry,
};
use actix_web::{HttpResponse, Responder, get, web};

#[get("/caiso/node_table/all")]
async fn api_get_all(user: AuthenticatedUser, db: web::Data<CaisoDaLmpArchive>) -> impl Responder {
    log::debug!("CAISO PTID table requested by {}", user.claims.sub);

    let conn = open_with_retry(
        &db.duckdb_path,
        8,
        Duration::from_millis(25),
        AccessMode::ReadOnly,
    );
    if conn.is_err() {
        return HttpResponse::InternalServerError().body(format!(
            "Error opening DuckDB database: {}",
            conn.err().unwrap()
        ));
    }

    let ids = get_all(&conn.unwrap());
    match ids {
        Ok(vs) => HttpResponse::Ok().json(vs),
        Err(e) => HttpResponse::InternalServerError().body(e.to_string()),
    }
}

fn get_all(conn: &Connection) -> Result<Vec<Row>> {
    let yesterday_noon = ZonedDateTime::now()
        .in_tz("America/Los_Angeles")
        .unwrap()
        .date()
        .at(12, 0, 0, 0)
        .in_tz("America/Los_Angeles")
        .unwrap();
    let ts = yesterday_noon.strftime("%Y-%m-%dT%H:%M:%S%:z");
    let query = format!(
        r#"SELECT DISTINCT node_id FROM lmp WHERE hour_beginning = '{}' ORDER BY node_id;"#,
        ts
    );
    let mut stmt = conn.prepare(query.as_str()).unwrap();
    let res_iter = stmt.query_map([], |row| {
        Ok(Row {
            name: row.get::<usize, String>(0).unwrap(),
        })
    })?;
    let res: Vec<Row> = res_iter.map(|e| e.unwrap()).collect();
    Ok(res)
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Row {
    // pub r#type: LocationType,
    pub name: String,
}

#[cfg(test)]
mod tests {

    use std::{env, path::Path};

    use crate::api::auth::{JwtConfig, issue_token};
    use actix_web::App;
    use duckdb::{AccessMode, Result};

    use crate::db::prod_db::ProdDb;

    use super::*;

    #[test]
    fn test_names() -> Result<()> {
        let conn = open_with_retry(
            &ProdDb::caiso_dalmp().duckdb_path,
            8,
            Duration::from_millis(25),
            AccessMode::ReadOnly,
        )
        .unwrap();
        let names = get_all(&conn).unwrap();
        assert!(names.len() >= 110);
        Ok(())
    }

    #[actix_web::test]
    async fn test_get_data_api() {
        let jwt = JwtConfig {
            secret: "a-test-secret-that-is-at-least-32-bytes".into(),
            issuer: "bust-api-test".into(),
            secure_cookie: false,
            auth_required: true,
        };
        let token = issue_token("test-user", &jwt, 300).unwrap();

        let data = web::Data::new(ProdDb::caiso_dalmp());
        let app = actix_web::test::init_service(
            App::new()
                .app_data(actix_web::web::Data::new(crate::api::auth::test_config()))
                .app_data(web::Data::new(jwt))
                .app_data(data)
                .service(api_get_all),
        )
        .await;

        let req = actix_web::test::TestRequest::get()
            .insert_header((
                "Authorization",
                format!("Bearer {}", crate::api::auth::test_token()),
            ))
            .uri("/caiso/node_table/all")
            .insert_header(("Authorization", format!("Bearer {token}")))
            .to_request();

        let resp = actix_web::test::call_service(&app, req).await;
        assert!(resp.status().is_success());
    }

    #[test]
    fn api_status() -> Result<(), reqwest::Error> {
        dotenvy::from_path(Path::new(".env/test.env")).unwrap();
        let url = format!("{}/caiso/node_table/all", env::var("RUST_SERVER").unwrap(),);
        let response = reqwest::blocking::Client::new()
            .get(url)
            .bearer_auth(crate::api::auth::test_live_token())
            .send()?
            .text()?;
        let vs: Vec<Row> = serde_json::from_str(&response).unwrap();
        assert!(vs.len() > 1000);
        // println!("{:?}", vs.iter().take(5).collect::<Vec<&Row>>());
        Ok(())
    }
}
