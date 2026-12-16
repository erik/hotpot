use std::path::Path;
use std::sync::Mutex;

use serde::Deserialize;
use sqlite_wasm_rs::WasmOsCallback;
use sqlite_wasm_vfs::sahpool::{OpfsSAHPoolCfgBuilder, install};
use wasm_bindgen::prelude::*;

use hotpot_core::db::{self, Config, Database};
use hotpot_core::params::{FilterParams, StyleParams, TileYParam};
use hotpot_core::raster;
use hotpot_core::tile::Tile;
use hotpot_core::{activity, inspect};

fn js(err: impl std::fmt::Display) -> JsError {
    JsError::new(&format!("{err:#}"))
}

/// `query` is the URL query string decoded into a JSON object of strings.
fn parse<T: for<'de> Deserialize<'de>>(query: &str) -> Result<T, JsError> {
    serde_json::from_str(query).map_err(js)
}

#[wasm_bindgen]
pub struct Hotpot {
    db: Mutex<rusqlite::Connection>,
    config: Config,
}

#[wasm_bindgen]
impl Hotpot {
    pub async fn open(path: String) -> Result<Hotpot, JsError> {
        install::<WasmOsCallback>(&OpfsSAHPoolCfgBuilder::new().build(), true)
            .await
            .map_err(js)?;
        let db = db::connect(Path::new(&path)).map_err(js)?;
        let config = db.load_config().map_err(js)?;
        Ok(Hotpot { db, config })
    }

    /// Returns the HTTP status the server's `/upload` would respond with.
    pub fn import(&self, name: &str, bytes: Vec<u8>) -> Result<u16, JsError> {
        let Some((kind, comp)) = activity::get_file_type(name) else {
            return Ok(415);
        };
        let Ok(Some(activity)) = activity::read(std::io::Cursor::new(bytes), kind, comp) else {
            return Ok(422);
        };
        let mut conn = self.db.connection().map_err(js)?;
        activity::upsert(&mut conn, &format!("upload:{name}"), activity, &self.config)
            .map_err(js)?;
        Ok(200)
    }

    pub fn activity_count(&self, query: &str) -> Result<usize, JsError> {
        let filter: FilterParams = parse(query)?;
        self.db.activity_count(&filter.into()).map_err(js)
    }

    pub fn properties(&self) -> Result<String, JsError> {
        let props = self.db.count_properties().map_err(js)?;
        serde_json::to_string(&props).map_err(js)
    }

    /// The whole database as a SQLite file, usable by the native server.
    pub fn export(&self) -> Result<Vec<u8>, JsError> {
        let mut conn = self.db.connection().map_err(js)?;
        let data = conn.serialize(rusqlite::MAIN_DB).map_err(js)?;
        Ok(data.to_vec())
    }

    /// Activities near a map click, as a GeoJSON FeatureCollection.
    pub fn inspect(
        &self,
        lng: f64,
        lat: f64,
        radius: f64,
        zoom: u8,
        query: &str,
    ) -> Result<String, JsError> {
        let filter: FilterParams = parse(query)?;
        let center = inspect::click_center(lng, lat, radius, zoom).map_err(js)?;
        let activities =
            inspect::activities_at(&self.db, &self.config, &filter.into(), center, radius, zoom)
                .map_err(js)?;
        serde_json::to_string(&activities).map_err(js)
    }

    /// `bounds` is `west,south,east,north`. Returns a PNG.
    pub fn render(
        &self,
        bounds: &str,
        width: u32,
        height: u32,
        query: &str,
    ) -> Result<Vec<u8>, JsError> {
        let viewport = raster::export_viewport(bounds, width, height).map_err(js)?;
        let filter: FilterParams = parse(query)?;
        let style: StyleParams = parse(query)?;
        let gradient = style.gradient().map_err(js)?;
        raster::render_view(
            viewport,
            gradient,
            width,
            height,
            &filter.into(),
            &self.db,
            &self.config,
        )
        .map_err(js)
    }

    pub fn gradient_presets() -> String {
        raster::presets_json()
    }

    /// `y` is the `y` path segment, e.g. `"42"` or `"42@2x"`.
    pub fn tile(&self, z: u8, x: u32, y: &str, query: &str) -> Result<Vec<u8>, JsError> {
        let y: TileYParam = y.parse().map_err(js)?;
        let filter: FilterParams = parse(query)?;
        let style: StyleParams = parse(query)?;
        let gradient = style.gradient().map_err(js)?;

        let tile = Tile::new(x, y.y, z);
        let raster = match self.config.source_level(z) {
            Some(_) => {
                raster::rasterize_tile(tile, y.tile_size, &filter.into(), &self.db, &self.config)
                    .map_err(js)?
            }
            None => None,
        };
        Ok(match raster {
            Some(r) => r.encode_png(gradient),
            None => raster::encode_empty_png(1, 1, gradient),
        })
    }
}
