use std::path::Path;

use serde::de::DeserializeOwned;
use sqlite_wasm_rs::WasmOsCallback;
use sqlite_wasm_vfs::sahpool::{OpfsSAHPoolCfgBuilder, install};
use wasm_bindgen::prelude::*;

use crate::db::{Config, Database};
use crate::params::{FilterParams, InspectParams, RenderParams, StyleParams, TileYParam};
use crate::raster;
use crate::tile::Tile;
use crate::{activity, inspect};

fn fmt_js_err(err: impl std::fmt::Display) -> JsError {
    JsError::new(&format!("{err:#}"))
}

/// `s` is a URL query string, without the leading `?`.
fn parse_query<T: DeserializeOwned>(s: &str) -> Result<T, JsError> {
    serde_urlencoded::from_str(s).map_err(fmt_js_err)
}

#[wasm_bindgen]
pub struct WasmBinding {
    db: Database,
    config: Config,
}

#[wasm_bindgen]
impl WasmBinding {
    pub async fn open(path: &str) -> Result<WasmBinding, JsError> {
        install::<WasmOsCallback>(&OpfsSAHPoolCfgBuilder::new().build(), true)
            .await
            .map_err(fmt_js_err)?;
        let db = Database::new(Path::new(path)).map_err(fmt_js_err)?;
        let config = db.load_config().map_err(fmt_js_err)?;
        Ok(WasmBinding { db, config })
    }

    /// Returns the HTTP status the server's `/upload` would respond with.
    pub fn import_activity(&self, name: &str, bytes: Vec<u8>) -> Result<u16, JsError> {
        let Some((kind, comp)) = activity::get_file_type(name) else {
            return Ok(415);
        };
        let Ok(Some(activity)) = activity::read(std::io::Cursor::new(bytes), kind, comp) else {
            return Ok(422);
        };
        let mut conn = self.db.connection().map_err(fmt_js_err)?;
        activity::upsert(&mut conn, &format!("upload:{name}"), activity, &self.config)
            .map_err(fmt_js_err)?;
        Ok(200)
    }

    pub fn activity_count(&self, query: &str) -> Result<usize, JsError> {
        let filter: FilterParams = parse_query(query)?;
        self.db.activity_count(&filter.into()).map_err(fmt_js_err)
    }

    pub fn activity_properties(&self) -> Result<String, JsError> {
        let props = self.db.count_properties().map_err(fmt_js_err)?;
        serde_json::to_string(&props).map_err(fmt_js_err)
    }

    /// The whole database as a SQLite file, usable by the native server.
    pub fn export_database(&self) -> Result<js_sys::Uint8Array, JsError> {
        let mut conn = self.db.connection().map_err(fmt_js_err)?;
        let data = conn.serialize(rusqlite::MAIN_DB).map_err(fmt_js_err)?;
        Ok(js_sys::Uint8Array::from(&*data))
    }

    pub fn inspect_activities(&self, query: &str) -> Result<String, JsError> {
        let params: InspectParams = parse_query(query)?;
        let filter: FilterParams = parse_query(query)?;
        let center = params.center().map_err(fmt_js_err)?;
        let activities = inspect::activities_at(
            &self.db,
            &self.config,
            &filter.into(),
            center,
            params.radius,
            params.zoom,
        )
        .map_err(fmt_js_err)?;
        serde_json::to_string(&activities).map_err(fmt_js_err)
    }

    pub fn render_view(&self, query: &str) -> Result<Vec<u8>, JsError> {
        let params: RenderParams = parse_query(query)?;
        let viewport = params.viewport().map_err(fmt_js_err)?;
        let filter: FilterParams = parse_query(query)?;
        let style: StyleParams = parse_query(query)?;
        let gradient = style.gradient().map_err(fmt_js_err)?;
        raster::render_view(
            viewport,
            gradient,
            params.width,
            params.height,
            &filter.into(),
            &self.db,
            &self.config,
        )
        .map_err(fmt_js_err)
    }

    pub fn gradient_presets() -> String {
        raster::presets_json()
    }

    /// `y` is the `y` path segment, e.g. `"42"` or `"42@2x"`.
    pub fn render_tile(&self, z: u8, x: u32, y: &str, query: &str) -> Result<Vec<u8>, JsError> {
        let y: TileYParam = y.parse().map_err(fmt_js_err)?;
        let filter: FilterParams = parse_query(query)?;
        let style: StyleParams = parse_query(query)?;
        let gradient = style.gradient().map_err(fmt_js_err)?;

        let tile = Tile::new(x, y.y, z);
        if self.config.source_level(z).is_none() {
            return Ok(raster::encode_empty_png(1, 1, gradient));
        }
        let raster =
            raster::rasterize_tile(tile, y.tile_size, &filter.into(), &self.db, &self.config)
                .map_err(fmt_js_err)?;
        Ok(match raster {
            Some(r) => r.encode_png(gradient),
            None => raster::encode_empty_png(1, 1, gradient),
        })
    }
}
