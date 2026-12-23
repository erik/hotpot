use std::str::FromStr;

use anyhow::{Result, anyhow};
use serde::{Deserialize, Deserializer};
use time::Date;

use crate::db::ActivityFilter;
use crate::filter::PropertyFilter;
use crate::raster::{self, LinearGradient};
use crate::tile::{LngLat, WebMercator, WebMercatorViewport, mercator_pixel_scale};

/// Shared filter params
#[derive(Debug, Deserialize)]
pub struct FilterParams {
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
pub struct StyleParams {
    #[serde(default)]
    color: Option<String>,
    #[serde(default)]
    gradient: Option<LinearGradient>,
}

impl StyleParams {
    pub fn gradient(&self) -> Result<&LinearGradient, &'static str> {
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

/// Handle the `y` part of an `/z/x/y` or `/z/x/y@2x` URL
pub struct TileYParam {
    pub y: u32,
    pub tile_size: u32,
}

impl FromStr for TileYParam {
    type Err = String;

    fn from_str(param: &str) -> Result<Self, Self::Err> {
        let (y_str, size) = param.split_once('@').unwrap_or((param, "1x"));

        let y = u32::from_str(y_str).map_err(|err| err.to_string())?;
        let tile_size = match size {
            "small" => 256,
            "1x" => 512,
            "2x" => 1024,
            _ => return Err(format!("invalid tile size: {}", size)),
        };

        Ok(TileYParam { tile_size, y })
    }
}

impl<'de> Deserialize<'de> for TileYParam {
    fn deserialize<D>(deserializer: D) -> Result<TileYParam, D::Error>
    where
        D: Deserializer<'de>,
    {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Deserialize)]
pub struct InspectParams {
    lng: f64,
    lat: f64,
    pub radius: f64,
    pub zoom: u8,
}

impl InspectParams {
    /// Validates a map click lookup and returns its center.
    pub fn center(&self) -> Result<WebMercator, &'static str> {
        const MAX_ZOOM: u8 = 22;
        const MAX_RADIUS_PX: f64 = 64.0;

        if self.zoom > MAX_ZOOM {
            return Err("zoom out of bounds");
        }

        let center = LngLat::new(self.lng, self.lat)
            .xy()
            .ok_or("lng/lat out of bounds")?;
        let radius_px = self.radius * center.meter_scale() * mercator_pixel_scale(self.zoom, 256);
        if self.radius <= 0.0 || !self.radius.is_finite() || radius_px > MAX_RADIUS_PX {
            return Err("radius out of bounds");
        }

        Ok(center)
    }
}

#[derive(Debug, Deserialize)]
pub struct RenderParams {
    bounds: String,
    pub width: u32,
    pub height: u32,
}

impl RenderParams {
    /// Validates an image export request and returns its viewport.
    pub fn viewport(&self) -> Result<WebMercatorViewport> {
        if !(1..=3000).contains(&self.width) || !(1..=3000).contains(&self.height) {
            return Err(anyhow!("width/height must be in bounds [1, 3000]"));
        }
        self.bounds
            .parse()
            .map_err(|err| anyhow!("invalid viewport given: {err:?}"))
    }
}
