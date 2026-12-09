use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::Cursor;
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, anyhow};
use axum::Router;
use axum::body::{Body, HttpBody};
use axum::extract::Request;
use axum::extract::{DefaultBodyLimit, Multipart, Path, Query, RawQuery, State};
use axum::http::{HeaderMap, Method, StatusCode, Uri, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum_extra::headers::Authorization;
use axum_extra::headers::authorization::Bearer;
use axum_extra::{TypedHeader, headers};
use rust_embed::Embed;
use serde::{Deserialize, Deserializer};
use time::Date;
use tokio::runtime::Runtime;
use tower_http::cors::{Any, CorsLayer};
use tower_http::trace::{DefaultOnFailure, TraceLayer};
use tracing::Level;

use crate::db::{ActivityFilter, Config as DbConfig, Database};
use crate::external::garmin::{GarminAuth, GarminClient};
use crate::external::intervals_icu::{IntervalsIcuAuth, IntervalsIcuClient};
use crate::filter::PropertyFilter;
use crate::raster::LinearGradient;
use crate::strava;
use crate::strava::StravaAuth;
use crate::tile::{LngLat, Tile, WebMercatorViewport, mercator_pixel_scale};
use crate::{activity, inspect, raster};

#[derive(Clone)]
pub struct Config {
    pub cors: bool,
    pub upload_token: Option<String>,
    pub routes: RouteConfig,
}

#[derive(Clone, Default)]
pub struct RouteConfig {
    pub tiles: bool,
    pub strava_webhook: bool,
    pub strava_auth: bool,
    pub upload: bool,
    pub render: bool,
    pub fetch: bool,
    pub inspect: bool,
}

#[derive(Embed)]
#[folder = "src/web/"]
struct StaticAsset;

#[derive(Clone)]
pub struct AppState {
    pub db: Arc<Database>,
    pub db_config: Arc<DbConfig>,
    pub strava: Option<StravaAuth>,
    pub intervals_icu: Option<IntervalsIcuAuth>,
    pub garmin: Option<GarminAuth>,
    pub config: Config,
}

impl Config {
    fn build_router<S>(&self, db: Database) -> Result<Router<S>> {
        let span = tracing::span!(Level::INFO, "build_router");
        let _guard = span.enter();

        let trace = TraceLayer::new_for_http()
            .on_response(trace_request)
            .on_failure(DefaultOnFailure::new());

        let mut router = Router::new();
        if self.routes.tiles {
            tracing::info!("/ (web ui)");
            tracing::info!("/tile/{{z}}/{{x}}/{{y}} (tile rendering)");

            router = router
                .route("/", get(index))
                .route("/static/{*path}", get(static_file))
                .route("/tile/{z}/{x}/{y}", get(render_tile))
                .route("/style.json", get(style_json))
                .route("/api/activity-count", get(get_activity_count));
        }

        let mut strava_routes = Router::new();
        let mut use_strava_auth = false;
        if self.routes.strava_webhook {
            tracing::info!("/strava/webhook (strava activity upload webhook)");

            strava_routes = strava_routes.merge(strava::webhook_routes());
            use_strava_auth = true;
        }

        if self.routes.strava_auth {
            tracing::info!("/strava/auth (strava api oauth)");

            strava_routes = strava_routes.merge(strava::auth_routes());
            use_strava_auth = true;
        }

        if use_strava_auth {
            router = router.nest("/strava", strava_routes);
        }

        if self.routes.upload {
            tracing::info!("/upload (http activity upload)");

            if self.upload_token.is_none() {
                tracing::warn!(
                    "HOTPOT_UPLOAD_TOKEN not set, unauthenticated uploads will be allowed"
                );
            }

            router = router
                .route("/upload", post(upload_activity))
                .layer(DefaultBodyLimit::max(15 * 1024 * 1024));
        }

        if self.routes.render {
            tracing::info!("/render (image export)");

            router = router.route("/render", get(render_viewport));
        }

        if self.routes.inspect {
            tracing::info!("/api/activities/inspect (activity lookup)");

            router = router.route("/api/activities/inspect", get(get_activities_inspect));
        }

        if self.routes.fetch {
            tracing::info!("/fetch/{{source}}");

            router = router.route("/fetch/{source}", post(fetch_source));
        }

        if self.cors {
            let cors = CorsLayer::new()
                .allow_methods([Method::GET])
                .allow_origin(Any);

            router = router.layer(cors);
        }

        // TODO: possibly better better as an Option
        let strava = if use_strava_auth {
            let auth = StravaAuth::from_env().map_err(|err| {
                anyhow!(
                    "Failed to load Strava credentials from environment: {}",
                    err
                )
            })?;

            Some(auth)
        } else {
            None
        };

        let db_config = db.load_config()?;

        let router = router
            .layer(axum::middleware::from_fn(store_request_data))
            .layer(trace)
            .with_state(AppState {
                config: self.clone(),
                strava,
                intervals_icu: IntervalsIcuAuth::from_env(),
                garmin: GarminAuth::from_env(),
                db: Arc::new(db),
                db_config: Arc::new(db_config),
            });

        Ok(router)
    }
}

async fn run_async(addr: SocketAddr, db: Database, config: Config) -> Result<()> {
    tracing::info!("starting server on http://{}", addr);
    let router = config.build_router(db)?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, router).await?;

    Ok(())
}

pub fn run_blocking(addr: SocketAddr, db: Database, config: Config) -> Result<()> {
    let rt = Runtime::new()?;
    let fut = run_async(addr, db, config);
    rt.block_on(fut)?;
    Ok(())
}

async fn style_json(
    TypedHeader(host): TypedHeader<headers::Host>,
    RawQuery(query): RawQuery,
) -> impl IntoResponse {
    let query = query.map(|q| format!("?{q}")).unwrap_or_default();

    axum::Json(serde_json::json!({
        "version": 8,
        "sources": {
            "hotpot": {
                "type": "raster",
                "tiles": [format!("http://{host}/tile/{{z}}/{{x}}/{{y}}{query}")],
                "tileSize": 256,
            },
        },
        "layers": [
            {"id": "background", "type": "background", "paint": {"background-color": "#000"}},
            {"id": "hotpot", "type": "raster", "source": "hotpot"},
        ],
    }))
}

async fn index(State(AppState { config, db, .. }): State<AppState>) -> impl IntoResponse {
    let index_file = StaticAsset::get("index.html").expect("missing file");
    let html = std::str::from_utf8(&index_file.data).expect("valid utf8");
    let properties = db
        .count_properties()
        .and_then(|props| Ok(serde_json::to_string(&props)?))
        .unwrap_or_else(|err| {
            tracing::error!("failed to generate activity properties: {:?}", err);
            "{}".to_string()
        });

    let gradient_presets = serde_json::to_string(
        &raster::PRESETS
            .iter()
            .map(|p| {
                serde_json::json!({
                    "name": p.name,
                    "theme": p.theme,
                    "stops": p.stops_string(),
                })
            })
            .collect::<Vec<_>>(),
    )
    .expect("serializable");

    // Dynamically inject config
    let html = html.replace(
        "// $INJECT$",
        format!(
            "\
            globalThis.UPLOADS_ENABLED = {};
            globalThis.RENDER_ENABLED = {};
            globalThis.INSPECT_ENABLED = {};
            globalThis.ACTIVITY_PROPERTIES = {};
            globalThis.GRADIENT_PRESETS = {};
        ",
            config.routes.upload,
            config.routes.render,
            config.routes.inspect,
            properties,
            gradient_presets,
        )
        .as_str(),
    );

    axum::response::Html(html)
}

async fn static_file(uri: Uri) -> impl IntoResponse {
    let path = uri.path().trim_start_matches('/');

    match StaticAsset::get(path) {
        Some(content) => {
            let mime = match path.split_once('.') {
                Some((_, "js")) => "text/javascript",
                Some((_, "css")) => "text/css",
                _ => "application/octet-stream",
            };
            ([(header::CONTENT_TYPE, mime)], content.data).into_response()
        }

        None => (StatusCode::NOT_FOUND, "404 Not Found").into_response(),
    }
}

/// Shared filter params
#[derive(Debug, Deserialize)]
struct FilterParams {
    #[serde(default, with = "crate::date::parse")]
    before: Option<Date>,
    #[serde(default, with = "crate::date::parse")]
    after: Option<Date>,
    #[serde(default)]
    filter: Option<PropertyFilter>,
}

impl From<FilterParams> for ActivityFilter {
    fn from(params: FilterParams) -> Self {
        ActivityFilter::new(params.before, params.after, params.filter)
    }
}

#[derive(Debug, Deserialize)]
struct StyleParams {
    #[serde(default)]
    color: Option<String>,
    #[serde(default)]
    gradient: Option<LinearGradient>,
}

impl StyleParams {
    fn gradient(&self) -> Result<&LinearGradient, &'static str> {
        match (&self.gradient, self.color.as_deref()) {
            (Some(gradient), None) => Ok(gradient),
            (Some(_), Some(_)) => Err("cannot specify both gradient and color"),
            (None, None) => Ok(&raster::ORANGE.gradient),
            (None, Some(name)) => raster::preset(name)
                .map(|p| &p.gradient)
                .ok_or("invalid color name"),
        }
    }
}

#[derive(Debug, Deserialize)]
struct RenderViewQueryParams {
    bounds: String,
    width: u32,
    height: u32,
}

#[derive(Debug, Deserialize)]
struct InspectQueryParams {
    lng: f64,
    lat: f64,
    radius: f64,
    zoom: u8,
}

/// Handle the `y` part of an `/z/x/y` or `/z/x/y@2x` URL
struct TileYParam {
    y: u32,
    tile_size: u32,
}

impl<'de> Deserialize<'de> for TileYParam {
    fn deserialize<D>(deserializer: D) -> Result<TileYParam, D::Error>
    where
        D: Deserializer<'de>,
    {
        let param = String::deserialize(deserializer)?;
        let (y_str, size) = param.split_once('@').unwrap_or((&param, "1x"));

        let y = u32::from_str(y_str).map_err(serde::de::Error::custom)?;
        let tile_size = match size {
            "small" => 256,
            "1x" => 512,
            "2x" => 1024,
            _ => {
                return Err(serde::de::Error::custom(format!(
                    "invalid tile size: {}",
                    size
                )));
            }
        };

        Ok(TileYParam { tile_size, y })
    }
}

async fn get_activity_count(
    State(AppState { db, .. }): State<AppState>,
    Query(filter): Query<FilterParams>,
    Query(_style): Query<StyleParams>,
) -> impl IntoResponse {
    let num_activities = db
        .activity_count(&filter.into())
        .expect("failed to count activities");

    (StatusCode::OK, num_activities.to_string()).into_response()
}

async fn get_activities_inspect(
    State(AppState { db, db_config, .. }): State<AppState>,
    Query(params): Query<InspectQueryParams>,
    Query(filter): Query<FilterParams>,
) -> impl IntoResponse {
    const MAX_ZOOM: u8 = 22;
    const MAX_RADIUS_PX: f64 = 64.0;

    if !params.lng.is_finite() || !params.lat.is_finite() {
        return (StatusCode::BAD_REQUEST, "lng/lat out of bounds").into_response();
    }

    if params.zoom > MAX_ZOOM {
        return (StatusCode::BAD_REQUEST, "zoom out of bounds").into_response();
    }

    let Some(center) = LngLat::new(params.lng, params.lat).xy() else {
        return (StatusCode::BAD_REQUEST, "lng/lat out of bounds").into_response();
    };

    let radius_px = params.radius * center.meter_scale() * mercator_pixel_scale(params.zoom, 256);
    if params.radius <= 0.0 || !params.radius.is_finite() || radius_px > MAX_RADIUS_PX {
        return (StatusCode::BAD_REQUEST, "radius out of bounds").into_response();
    }

    match inspect::activities_at(
        &db,
        &db_config,
        &filter.into(),
        center,
        params.radius,
        params.zoom,
    )
    .and_then(|geojson| Ok(serde_json::to_vec(&geojson)?))
    {
        Ok(body) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/geo+json")],
            body,
        )
            .into_response(),
        Err(err) => {
            tracing::error!("error looking up activities: {:?}", err);
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

async fn render_viewport(
    State(AppState { db, db_config, .. }): State<AppState>,
    Query(params): Query<RenderViewQueryParams>,
    Query(filter): Query<FilterParams>,
    Query(style): Query<StyleParams>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let viewport = match WebMercatorViewport::from_str(&params.bounds) {
        Ok(viewport) => viewport,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                format!("invalid viewport given: {:?}", err),
            )
                .into_response();
        }
    };

    if params.height == 0 || params.height > 3000 || params.width == 0 || params.width > 3000 {
        return (
            StatusCode::BAD_REQUEST,
            "width/height must be in bounds [1, 3000]",
        )
            .into_response();
    }

    let filter = ActivityFilter::from(filter);

    let etag = match check_etag(&db, &headers) {
        Ok(etag) => etag,
        Err(status) => return status.into_response(),
    };

    let gradient = match style.gradient() {
        Ok(value) => value,
        Err(err) => return (StatusCode::BAD_REQUEST, err).into_response(),
    };

    raster::render_view(
        viewport,
        gradient,
        params.width,
        params.height,
        &filter,
        &db,
        &db_config,
    )
    .and_then(|png| {
        Ok(cached_response(StatusCode::OK, &etag)
            .header(header::CONTENT_TYPE, "image/png")
            .body(png)?
            .into_parts()
            .into_response())
    })
    .unwrap_or_else(|err| {
        tracing::error!("error rendering tile: {:?}", err);
        StatusCode::INTERNAL_SERVER_ERROR.into_response()
    })
}

async fn render_tile(
    State(AppState { db, db_config, .. }): State<AppState>,
    Path((z, x, y_param)): Path<(u8, u32, TileYParam)>,
    Query(filter): Query<FilterParams>,
    Query(style): Query<StyleParams>,
    headers: HeaderMap,
) -> impl IntoResponse {
    // Fail fast when tile is higher zoom level than we store data for.
    if db_config.source_level(z).is_none() {
        return StatusCode::NOT_FOUND.into_response();
    }

    let etag = match check_etag(&db, &headers) {
        Ok(etag) => etag,
        Err(status) => return status.into_response(),
    };

    let tile = Tile::new(x, y_param.y, z);
    let gradient = match style.gradient() {
        Ok(value) => value,
        Err(err) => return (StatusCode::BAD_REQUEST, err).into_response(),
    };

    raster::rasterize_tile(tile, y_param.tile_size, &filter.into(), &db, &db_config)
        .and_then(|raster| match raster {
            Some(raster) => Ok(cached_response(StatusCode::OK, &etag)
                .header(header::CONTENT_TYPE, "image/png")
                .body(raster.encode_png(gradient))?
                .into_parts()
                .into_response()),
            None => Ok(cached_response(StatusCode::NO_CONTENT, &etag)
                .body(Body::empty())
                .unwrap()
                .into_response()),
        })
        .unwrap_or_else(|err| {
            tracing::error!("error rendering tile: {:?}", err);
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        })
}

// Build a partial response with Cache-Control and Etag headers set.
//
// - `public`: Allows caching by any cache (CDNs, proxies, browsers)
// - `max-age=0`: Forces revalidation on every request to ensure freshness
// - `stale-while-revalidate=86400`: Allows using stale content for 24 hours
//
// This provides immediate responses to users while ensuring they eventually see fresh data,
// with graceful degradation if the server is unavailable.
fn cached_response(status: StatusCode, etag: &str) -> axum::http::response::Builder {
    Response::builder()
        .status(status)
        .header(header::ETAG, etag)
        .header(
            header::CACHE_CONTROL,
            "public, max-age=0, stale-while-revalidate=86400",
        )
}

// Right now we assume that if the activity count changes then new data was
// added. You could trivially come up with a counter-example for this, but why
// would you want to?
fn generate_etag(db: &Database) -> Result<String, StatusCode> {
    let activity_count = db
        .activity_count(&ActivityFilter::default())
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let mut hasher = DefaultHasher::new();
    activity_count.hash(&mut hasher);

    Ok(hasher.finish().to_string())
}

// Check if the request's ETag matches the current content
fn check_etag(db: &Database, headers: &HeaderMap) -> Result<String, StatusCode> {
    let client_etag = headers
        .get(header::IF_NONE_MATCH)
        .and_then(|s| s.to_str().ok())
        .map(|s| s.trim_matches('"'));

    let etag = generate_etag(db)?;
    if let Some(t) = client_etag
        && t == etag
    {
        return Err(StatusCode::NOT_MODIFIED);
    }

    Ok(etag)
}

fn is_authenticated(
    config: &Config,
    auth_header: Option<TypedHeader<Authorization<Bearer>>>,
) -> bool {
    match (&config.upload_token, auth_header) {
        (Some(expected), Some(actual)) => actual.0.token() == expected.as_str(),
        (Some(_), None) => false,
        (None, _) => true,
    }
}

async fn upload_activity(
    State(AppState {
        db,
        db_config,
        config,
        ..
    }): State<AppState>,
    auth_header: Option<TypedHeader<Authorization<Bearer>>>,
    mut multipart: Multipart,
) -> impl IntoResponse {
    if !is_authenticated(&config, auth_header) {
        return (StatusCode::UNAUTHORIZED, "bad token");
    }

    while let Some(field) = multipart.next_field().await.expect("to get form field") {
        if field.name() != Some("file") {
            continue;
        }

        let file_name = match field.file_name() {
            Some(f) => f.to_string(),
            None => return (StatusCode::BAD_REQUEST, "no filename"),
        };

        let Some((media_type, comp)) = activity::get_file_type(&file_name) else {
            return (StatusCode::UNSUPPORTED_MEDIA_TYPE, "unrecognized file type");
        };

        tracing::info!(
            "uploading file: {} (type: {:?}, compression: {:?})",
            file_name,
            media_type,
            comp
        );

        let bytes = field.bytes().await.unwrap();
        let reader = Cursor::new(bytes);
        let Ok(Some(activity)) = activity::read(reader, media_type, comp) else {
            return (StatusCode::UNPROCESSABLE_ENTITY, "couldn't read file");
        };

        let activity_id = format!("upload:{}", file_name);

        if let Err(err) = db
            .connection()
            .and_then(|mut conn| activity::upsert(&mut conn, &activity_id, activity, &db_config))
        {
            tracing::error!("failed to insert activity: {:?}", err);
            return (StatusCode::INTERNAL_SERVER_ERROR, "something went wrong");
        }
    }

    (StatusCode::OK, "activity added")
}

/// Number of days a fetch looks back for new activities when `?lookback` is not
/// given.
const DEFAULT_FETCH_LOOKBACK_DAYS: u32 = 30;

#[derive(Debug, Deserialize)]
struct FetchQueryParams {
    lookback: Option<u32>,
}

/// Fetch a single named source, ingesting any new activities. Returns `None` if
/// the source is unknown or has no credentials configured.
async fn run_fetch(state: &AppState, source: &str, lookback: u32) -> Option<Result<usize>> {
    match source {
        "intervals.icu" => {
            let auth = state.intervals_icu.as_ref()?;
            let client = IntervalsIcuClient::new(auth);
            Some(client.fetch(&state.db, &state.db_config, lookback).await)
        }
        "garmin" => {
            let auth = state.garmin.as_ref()?;
            Some(GarminClient::fetch_with(auth, &state.db, &state.db_config, lookback).await)
        }
        _ => None,
    }
}

async fn fetch_source(
    State(state): State<AppState>,
    Path(source): Path<String>,
    Query(params): Query<FetchQueryParams>,
    auth_header: Option<TypedHeader<Authorization<Bearer>>>,
) -> impl IntoResponse {
    if !is_authenticated(&state.config, auth_header) {
        return (StatusCode::UNAUTHORIZED, "bad token".to_string());
    }

    let lookback_days = params.lookback.unwrap_or(DEFAULT_FETCH_LOOKBACK_DAYS);

    match run_fetch(&state, &source, lookback_days).await {
        Some(Ok(n)) => (StatusCode::OK, format!("ingested {n} activities")),
        Some(Err(e)) => {
            tracing::error!("{source} fetch failed: {e}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "fetch failed".to_string(),
            )
        }
        None => (
            StatusCode::NOT_FOUND,
            format!("unknown or unconfigured source: {source}"),
        ),
    }
}

#[derive(Clone)]
struct RequestData {
    method: Method,
    uri: Uri,
}

async fn store_request_data(req: Request, next: Next) -> Response {
    let data = RequestData {
        method: req.method().clone(),
        uri: req.uri().clone(),
    };

    let mut res = next.run(req).await;
    res.extensions_mut().insert(data);

    res
}

fn trace_request(res: &Response, latency: Duration, _span: &tracing::Span) {
    let data = res.extensions().get::<RequestData>().unwrap();

    tracing::info!(
        status = %res.status().as_u16(),
        method = %data.method,
        uri = %data.uri,
        latency = ?latency,
        size = res.size_hint().exact(),
        "response"
    );
}

#[cfg(test)]
mod tests {
    use tower::ServiceExt;

    use super::*;

    #[tokio::test]
    async fn test_tile_caching() {
        let db = Database::memory().expect("db create");
        let conn = db.connection().expect("db connection");
        let router = Config {
            cors: false,
            upload_token: None,
            routes: RouteConfig {
                tiles: true,
                render: true,
                ..Default::default()
            },
        }
        .build_router(db)
        .unwrap();

        let request = axum::http::Request::builder()
            .uri("/tile/0/0/0")
            .body(Body::empty())
            .expect("tile request");

        let response = router.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);

        let etag = response.headers().get(header::ETAG).expect("to see etag");

        let request = axum::http::Request::builder()
            .uri("/tile/0/0/0")
            .header(header::IF_NONE_MATCH, etag.clone())
            .body(Body::empty())
            .expect("tile request w/ if-none-match");

        let response = router.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_MODIFIED);

        // now, modify the database and ensure we get a new etag
        conn.execute("INSERT INTO activities (file) VALUES (?)", ["foo"])
            .expect("to insert dummy activity");

        let request = axum::http::Request::builder()
            .uri("/tile/0/0/0")
            .header(header::IF_NONE_MATCH, etag.clone())
            .body(Body::empty())
            .expect("tile request");

        let response = router.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);

        let etag2 = response.headers().get(header::ETAG).unwrap().clone();
        assert_ne!(etag, etag2);
    }

    #[tokio::test]
    async fn test_upload_requires_token() {
        let db = Database::memory().expect("db create");
        let conn = db.connection().expect("db connection");
        let router = Config {
            cors: false,
            upload_token: Some("secret".to_string()),
            routes: RouteConfig {
                upload: true,
                ..Default::default()
            },
        }
        .build_router(db)
        .unwrap();

        let body = [
            b"--BOUNDARY\r\n\
              Content-Disposition: form-data; name=\"file\"; filename=\"sample.gpx\"\r\n\
              Content-Type: application/gpx+xml\r\n\r\n"
                .as_slice(),
            include_bytes!("../tests/fixtures/activities/sample.gpx"),
            b"\r\n--BOUNDARY--\r\n",
        ]
        .concat();
        let upload = |token: Option<&str>| {
            let mut request = axum::http::Request::builder()
                .method(Method::POST)
                .uri("/upload")
                .header(
                    header::CONTENT_TYPE,
                    "multipart/form-data; boundary=BOUNDARY",
                );
            if let Some(token) = token {
                request = request.header(header::AUTHORIZATION, format!("Bearer {token}"));
            }
            router
                .clone()
                .oneshot(request.body(Body::from(body.clone())).unwrap())
        };

        let count_activities = || -> i64 {
            conn.query_row("SELECT count(*) FROM activities", [], |r| r.get(0))
                .unwrap()
        };

        let response = upload(None).await.unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

        let response = upload(Some("wrong")).await.unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(count_activities(), 0);

        let response = upload(Some("secret")).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(count_activities(), 1);
    }
}
