use std::{
    env,
    error::Error as StdError,
    future::{Ready, ready},
    time::{SystemTime, UNIX_EPOCH},
};

use actix_web::cookie::{Cookie, SameSite, time::Duration};
use actix_web::{Error, FromRequest, HttpRequest, dev::Payload, error, web::Data};
use actix_web::{HttpResponse, Responder, get, post, web};
use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Header, Validation, decode, encode};
use serde::{Deserialize, Serialize};

const AUTH_COOKIE: &str = "bust_auth";

#[derive(Clone)]
pub struct JwtConfig {
    pub secret: String,
    pub issuer: String,
    pub secure_cookie: bool,
    pub auth_required: bool,
}

impl JwtConfig {
    pub fn from_env() -> Result<Self, Box<dyn StdError>> {
        let auth_required = env::var("AUTH_REQUIRED")
            .unwrap_or_else(|_| "true".into())
            .parse()
            .map_err(|_| "AUTH_REQUIRED must be true or false")?;
        let secret = if auth_required {
            let secret = env::var("JWT_SECRET")?;
            if secret.len() < 32 {
                return Err("JWT_SECRET must be at least 32 bytes".into());
            }
            secret
        } else {
            env::var("JWT_SECRET").unwrap_or_default()
        };

        Ok(Self {
            secret,
            issuer: env::var("JWT_ISSUER").unwrap_or_else(|_| "bust-api".into()),
            secure_cookie: env::var("JWT_COOKIE_SECURE")
                .unwrap_or_else(|_| "false".into())
                .parse()
                .map_err(|_| "JWT_COOKIE_SECURE must be true or false")?,
            auth_required,
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Claims {
    pub sub: String,
    pub iss: String,
    pub exp: usize,
}

#[derive(Clone, Debug)]
pub struct AuthenticatedUser {
    pub claims: Claims,
}

impl FromRequest for AuthenticatedUser {
    type Error = Error;
    type Future = Ready<Result<Self, Self::Error>>;

    fn from_request(req: &HttpRequest, _payload: &mut Payload) -> Self::Future {
        ready(authenticate(req))
    }
}

fn authenticate(req: &HttpRequest) -> Result<AuthenticatedUser, Error> {
    let config = req
        .app_data::<Data<JwtConfig>>()
        .ok_or_else(|| error::ErrorInternalServerError("JWT configuration is unavailable"))?;

    if !config.auth_required {
        return Ok(AuthenticatedUser {
            claims: Claims {
                sub: "anonymous".into(),
                iss: config.issuer.clone(),
                exp: usize::MAX,
            },
        });
    }

    let token = if let Some(authorization) = req.headers().get("Authorization") {
        let authorization = authorization
            .to_str()
            .map_err(|_| error::ErrorUnauthorized("Invalid Authorization header"))?;
        let (scheme, token) = authorization
            .split_once(' ')
            .ok_or_else(|| error::ErrorUnauthorized("Invalid Authorization header"))?;

        if !scheme.eq_ignore_ascii_case("bearer") || token.trim().is_empty() {
            return Err(error::ErrorUnauthorized("Expected a Bearer token"));
        }
        token.trim().to_owned()
    } else {
        req.cookie(AUTH_COOKIE)
            .map(|cookie| cookie.value().to_owned())
            .ok_or_else(|| error::ErrorUnauthorized("Missing authentication token.  Enter one at /auth/login"))?
    };

    let claims = validate_token(token.as_str(), config)
        .map_err(|_| error::ErrorUnauthorized("Invalid or expired token"))?;
    Ok(AuthenticatedUser { claims })
}

fn validate_token(token: &str, config: &JwtConfig) -> Result<Claims, jsonwebtoken::errors::Error> {
    let mut validation = Validation::new(Algorithm::HS256);
    validation.set_issuer(&[config.issuer.as_str()]);
    validation.leeway = 30;
    let decoding_key = DecodingKey::from_secret(config.secret.as_bytes())?;

    decode::<Claims>(token, &decoding_key, &validation).map(|token_data| token_data.claims)
}

#[cfg(test)]
pub(crate) fn test_config() -> JwtConfig {
    JwtConfig {
        secret: "a-test-secret-that-is-at-least-32-bytes".into(),
        issuer: "bust-api-test".into(),
        secure_cookie: false,
        auth_required: true,
    }
}

#[cfg(test)]
pub(crate) fn test_token() -> String {
    issue_token("test-user", &test_config(), 300).expect("test JWT should be issued")
}

#[cfg(test)]
pub(crate) fn test_live_token() -> String {
    let config =
        JwtConfig::from_env().expect("JWT configuration should be loaded in live API test");
    issue_token("test-user", &config, 300).expect("live test JWT should be issued")
}

#[derive(Deserialize)]
pub struct LoginForm {
    token: String,
}

#[get("/auth/login")]
pub async fn login_page() -> impl Responder {
    HttpResponse::Ok()
        .content_type("text/html; charset=utf-8")
        .body(
            r#"<!doctype html>
<html lang="en">
<head><meta charset="utf-8"><title>Bust login</title></head>
<body>
  <h1>Bust login</h1>
  <form method="post" action="/auth/login">
    <label for="token">JWT token</label><br>
    <input id="token" name="token" type="password" autocomplete="off" required size="80"><br>
    <button type="submit">Log in</button>
  </form>
</body>
</html>"#,
        )
}

#[post("/auth/login")]
pub async fn login(
    config: Data<JwtConfig>,
    form: web::Form<LoginForm>,
) -> Result<HttpResponse, Error> {
    let claims = validate_token(form.token.trim(), &config)
        .map_err(|_| error::ErrorUnauthorized("Invalid or expired token"))?;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| error::ErrorInternalServerError("System clock is before the Unix epoch"))?
        .as_secs();
    let max_age = i64::try_from(claims.exp.saturating_sub(now as usize))
        .map_err(|_| error::ErrorInternalServerError("Token expiration is too large"))?;
    let cookie = Cookie::build(AUTH_COOKIE, form.token.trim().to_owned())
        .path("/")
        .http_only(true)
        .secure(config.secure_cookie)
        .same_site(SameSite::Strict)
        .max_age(Duration::seconds(max_age))
        .finish();

    Ok(HttpResponse::SeeOther()
        .insert_header(("Location", "/"))
        .cookie(cookie)
        .finish())
}

#[post("/auth/logout")]
pub async fn logout(config: Data<JwtConfig>) -> HttpResponse {
    let cookie = Cookie::build(AUTH_COOKIE, "")
        .path("/")
        .http_only(true)
        .secure(config.secure_cookie)
        .same_site(SameSite::Strict)
        .max_age(Duration::ZERO)
        .finish();

    HttpResponse::SeeOther()
        .insert_header(("Location", "/auth/login"))
        .cookie(cookie)
        .finish()
}

// Useful for tests and for an eventual login/token endpoint.
pub fn issue_token(
    subject: impl Into<String>,
    config: &JwtConfig,
    valid_for_seconds: u64,
) -> Result<String, jsonwebtoken::errors::Error> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock is before the Unix epoch")
        .as_secs();

    let claims = Claims {
        sub: subject.into(),
        iss: config.issuer.clone(),
        exp: (now + valid_for_seconds) as usize,
    };

    let encoding_key = EncodingKey::from_secret(config.secret.as_bytes())?;

    encode(&Header::new(Algorithm::HS256), &claims, &encoding_key)
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::api::auth::JwtConfig;
    use actix_web::{App, get, test as actix_test};

    #[get("/protected")]
    async fn protected(user: AuthenticatedUser) -> HttpResponse {
        HttpResponse::Ok().body(user.claims.sub)
    }

    #[test]
    fn test_issue_token() {
        // let config = JwtConfig {
        //     secret: "password".into(), // not the real password, duh!
        //     issuer: "Polywatt".into(),
        //     secure_cookie: false,
        // };
        dotenvy::from_path_override(Path::new(".env/prod.env")).unwrap();
        let config = JwtConfig::from_env().expect("JWT_SECRET must be configured");

        // Expire on 2031-12-12
        // Use this token in all clients
        let token = issue_token("adrian@polywatt.us", &config, 5 * 31536000).unwrap();
        println!("Issued token: {}", token);
        assert!(!token.is_empty());

        // Decode the token to extract the expiration
        let exp = validate_token(&token, &config).unwrap().exp;
        println!(
            "Token expiration: {}",
            jiff::Timestamp::from_second(exp as i64).unwrap()
        );
    }

    #[actix_web::test]
    async fn login_cookie_authenticates_protected_route() {
        let config = JwtConfig {
            secret: "a-test-secret-that-is-at-least-32-bytes".into(),
            issuer: "bust-api-test".into(),
            secure_cookie: false,
            auth_required: true,
        };
        let token = issue_token("test-user", &config, 300).unwrap();
        let app = actix_test::init_service(
            App::new()
                .app_data(Data::new(config))
                .service(login)
                .service(protected),
        )
        .await;

        let login_request = actix_test::TestRequest::post()
            .uri("/auth/login")
            .set_form([("token", token.as_str())])
            .to_request();
        let login_response = actix_test::call_service(&app, login_request).await;
        assert_eq!(
            login_response.status(),
            actix_web::http::StatusCode::SEE_OTHER
        );
        let cookie = login_response
            .response()
            .cookies()
            .find(|cookie| cookie.name() == AUTH_COOKIE)
            .expect("login must set authentication cookie")
            .into_owned();
        assert_eq!(cookie.http_only(), Some(true));
        assert_eq!(cookie.same_site(), Some(SameSite::Strict));

        let protected_request = actix_test::TestRequest::get()
            .uri("/protected")
            .cookie(cookie)
            .to_request();
        let protected_response = actix_test::call_service(&app, protected_request).await;
        assert_eq!(protected_response.status(), actix_web::http::StatusCode::OK);
        let body = actix_test::read_body(protected_response).await;
        assert_eq!(body, "test-user");
    }

    #[actix_web::test]
    async fn protected_route_rejects_missing_token() {
        let app = actix_test::init_service(
            App::new()
                .app_data(Data::new(test_config()))
                .service(protected),
        )
        .await;

        let request = actix_test::TestRequest::get()
            .uri("/protected")
            .to_request();
        let response = actix_test::call_service(&app, request).await;

        assert_eq!(response.status(), actix_web::http::StatusCode::UNAUTHORIZED);
    }

    #[actix_web::test]
    async fn route_allows_missing_token_when_authentication_is_disabled() {
        let mut config = test_config();
        config.auth_required = false;
        let app =
            actix_test::init_service(App::new().app_data(Data::new(config)).service(protected))
                .await;

        let request = actix_test::TestRequest::get()
            .uri("/protected")
            .to_request();
        let response = actix_test::call_service(&app, request).await;

        assert_eq!(response.status(), actix_web::http::StatusCode::OK);
        let body = actix_test::read_body(response).await;
        assert_eq!(body, "anonymous");
    }
}
