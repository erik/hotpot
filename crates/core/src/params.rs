use std::str::FromStr;

use serde::{Deserialize, Deserializer};
use time::Date;

use crate::db::ActivityFilter;
use crate::filter::PropertyFilter;
use crate::raster::{self, LinearGradient};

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
