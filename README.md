# bust
Beginning Rust


To run one benchmark:
```rust
  cargo bench --bench count_hours_benchmark
```

 To run a development server:
 ```bash
 CARGO_BUILD_JOBS=1 cargo test -- --test-threads=1
 CARGO_BUILD_JOBS=1 cargo test -- --test-threads=3
 cargo build --bin server_bust
 ./target/debug/server_bust --env=test
 ```

The server expects `JWT_SECRET` (at least 32 bytes) and optionally `JWT_ISSUER`
in the environment. Routes accept either a Bearer token or the `bust_auth`
browser cookie. Authentication is enabled by default.

For a deployment where the API is trusted and authentication is unnecessary,
set `AUTH_REQUIRED=false`. The same routes can then be called without a token
or cookie, and `JWT_SECRET` is not required. Keep the default `AUTH_REQUIRED=true`
when the API is reachable by untrusted clients.

I've generated the `BUST_TOKEN` using `test_issue_token()` in auth.rs.  You can 
use that in your client code.   

**To view the json responses in the browser, you need to authenticate by storing a 
cookie in the browser.  Visit `/auth/login` and paste a pre-issued JWT to create 
that cookie. Browser cookies are insecure over plain HTTP by default for local 
development; set `JWT_COOKIE_SECURE=true` when serving over HTTPS.**



To release a new version:
 * Run `cargo test`
 ```bash
 cargo build --release
 cp ./target/release/server_bust ~/Software
 ~/Software/server_bust
 ``` 


To check which process uses the 8111 port:
`lsof -i :8111`


To release a bin file
* cargo build --bin update_isone_sevenday_solar_forecast_archive --release 
* cp ./target/release/update_isone_sevenday_solar_forecast_archive ~/Software

cargo build --bin update_hq_hydro_data --release 
cp ./target/release/update_hq_hydro_data ~/Software

