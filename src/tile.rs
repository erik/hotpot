use std::f64::consts::PI;
use std::ops::Range;
use std::str::FromStr;

use anyhow::{Result, anyhow};
use geo_types::{Coord, Point};

use crate::db::ActivityMask;

const EARTH_RADIUS_METERS: f64 = 6_378_137.0;
pub(crate) const EARTH_CIRCUMFERENCE: f64 = 2.0 * PI * EARTH_RADIUS_METERS;
const ORIGIN_OFFSET: f64 = EARTH_CIRCUMFERENCE / 2.0;

#[derive(Copy, Clone, Eq, PartialEq, Debug, Hash)]
pub struct Tile {
    pub x: u32,
    pub y: u32,
    pub z: u8,
}

#[derive(Copy, Clone, Debug)]
pub struct TileBounds {
    pub z: u8,
    pub xmin: u32,
    pub ymin: u32,
    pub xmax: u32,
    pub ymax: u32,
}

impl TileBounds {
    pub fn from(source_zoom: u8, tile: &Tile) -> TileBounds {
        assert!(
            source_zoom >= tile.z,
            "source level must be >= target level"
        );

        let zoom_steps = source_zoom - tile.z;

        TileBounds {
            z: source_zoom,
            xmin: tile.x << zoom_steps,
            ymin: tile.y << zoom_steps,
            xmax: (tile.x + 1) << zoom_steps,
            ymax: (tile.y + 1) << zoom_steps,
        }
    }
}

#[derive(Copy, Clone, PartialEq, Debug)]
pub struct LngLat(pub Point<f64>);

impl From<Point<f64>> for LngLat {
    fn from(pt: Point<f64>) -> Self {
        Self(pt)
    }
}

impl From<LngLat> for Point<f64> {
    fn from(ll: LngLat) -> Self {
        ll.0
    }
}

#[derive(Copy, Clone, PartialEq, Debug)]
pub struct WebMercator(pub Point<f64>);

impl From<Point<f64>> for WebMercator {
    fn from(pt: Point<f64>) -> Self {
        Self(pt)
    }
}

impl From<WebMercator> for Point<f64> {
    fn from(wm: WebMercator) -> Self {
        wm.0
    }
}

#[derive(Debug, Clone)]
pub struct WebMercatorViewport {
    pub sw: WebMercator,
    pub ne: WebMercator,
}

impl WebMercatorViewport {
    pub fn width(&self) -> f64 {
        self.ne.0.x() - self.sw.0.x()
    }

    pub fn height(&self) -> f64 {
        self.ne.0.y() - self.sw.0.y()
    }
}

impl FromStr for WebMercatorViewport {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        let parts: Vec<_> = s
            .split(',')
            .filter_map(|it| it.parse::<f64>().ok())
            .collect();

        if parts.len() != 4 {
            return Err(anyhow!("expected coordinates as 'west,south,east,north'"));
        }

        let sw = LngLat::new(parts[0], parts[1])
            .xy()
            .ok_or_else(|| anyhow!("south/western coord out of WebMercator bounds"))?;

        let ne = LngLat::new(parts[2], parts[3])
            .xy()
            .ok_or_else(|| anyhow!("north/eastern coord out of WebMercator bounds"))?;

        if sw.0.x() >= ne.0.x() {
            Err(anyhow!("east/west appear to be swapped"))
        } else if sw.0.y() >= ne.0.y() {
            Err(anyhow!("north/south appear to be swapped"))
        } else {
            Ok(WebMercatorViewport { sw, ne })
        }
    }
}

#[derive(Copy, Clone, PartialEq, Debug)]
pub struct BBox {
    pub left: f64,
    pub bot: f64,
    pub right: f64,
    pub top: f64,
}

impl BBox {
    const INSIDE: u8 = 0b0000;
    const LEFT: u8 = 0b0001;
    const RIGHT: u8 = 0b0010;
    const BOTTOM: u8 = 0b0100;
    const TOP: u8 = 0b1000;

    pub fn square(width: f64) -> Self {
        Self {
            left: 0.0,
            bot: 0.0,
            right: width,
            top: width,
        }
    }

    pub fn intersects_circle(&self, x: f64, y: f64, radius: f64) -> bool {
        // Get nearest point on/in bbox
        let nx = x.clamp(self.left, self.right);
        let ny = y.clamp(self.bot, self.top);

        // Distance from nearest point to center of circle <= radius
        let dx = nx - x;
        let dy = ny - y;
        dx * dx + dy * dy <= radius * radius
    }

    fn compute_edges(&self, x: f64, y: f64) -> u8 {
        let mut code = 0;

        if x < self.left {
            code |= Self::LEFT;
        } else if x > self.right {
            code |= Self::RIGHT;
        }

        if y < self.bot {
            code |= Self::BOTTOM;
        } else if y > self.top {
            code |= Self::TOP;
        }

        code
    }

    /// Clip the line segment [start, end] to tile boundaries and return updated points.
    ///
    /// Implementation of the Cohen-Sutherland line clipping algorithm.
    pub fn clip_line(
        &self,
        start: &WebMercator,
        end: &WebMercator,
    ) -> Option<(WebMercator, WebMercator)> {
        let (mut x0, mut y0) = (start.0.x(), start.0.y());
        let (mut x1, mut y1) = (end.0.x(), end.0.y());

        let mut edge_start = self.compute_edges(x0, y0);
        let mut edge_end = self.compute_edges(x1, y1);

        loop {
            if (edge_start | edge_end) == Self::INSIDE {
                // Both points inside, no clipping needed
                return Some((Point::new(x0, y0).into(), Point::new(x1, y1).into()));
            } else if (edge_start & edge_end) != Self::INSIDE {
                // Both points outside on the same edge, no intersection.
                return None;
            } else {
                // failed both tests, so calculate the line segment to clip
                // from an outside point to an intersection with clip edge

                // At least one endpoint is outside the clip rectangle; pick it.
                let intersect = if edge_start > edge_end {
                    edge_start
                } else {
                    edge_end
                };

                let dx = x1 - x0;
                let dy = y1 - y0;

                let x: f64;
                let y: f64;

                if (intersect & Self::TOP) != 0 {
                    x = x0 + (dx * (self.top - y0)) / dy;
                    y = self.top;
                } else if (intersect & Self::BOTTOM) != 0 {
                    x = x0 + (dx * (self.bot - y0)) / dy;
                    y = self.bot;
                } else if (intersect & Self::RIGHT) != 0 {
                    x = self.right;
                    y = y0 + (dy * (self.right - x0)) / dx;
                } else if (intersect & Self::LEFT) != 0 {
                    x = self.left;
                    y = y0 + (dy * (self.left - x0)) / dx;
                } else {
                    unreachable!("no intersection")
                };

                if intersect == edge_start {
                    x0 = x;
                    y0 = y;
                    edge_start = self.compute_edges(x0, y0);
                } else {
                    x1 = x;
                    y1 = y;
                    edge_end = self.compute_edges(x1, y1);
                }
            }
        }
    }
}

/// Pixels per (mercator) meter at zoom level for given tile width
pub fn mercator_pixel_scale(zoom: u8, tile_extent: u32) -> f64 {
    debug_assert!((1u32 << zoom).checked_mul(tile_extent).is_some());
    ((1 << zoom) * tile_extent) as f64 / EARTH_CIRCUMFERENCE
}

impl WebMercator {
    /// Scale factor to convert ground meters into Mercator units at this point.
    pub fn meter_scale(&self) -> f64 {
        (self.0.y() / EARTH_RADIUS_METERS).cosh()
    }

    /// Return the tile coordinate for this point at the given zoom level.
    pub fn tile(&self, zoom: u8) -> Tile {
        let num_tiles = (1u32 << zoom) as f64;
        let scale = num_tiles / EARTH_CIRCUMFERENCE;

        let max = num_tiles - 1.0;
        let x = (scale * (self.0.x() + ORIGIN_OFFSET))
            .floor()
            .clamp(0.0, max) as u32;
        let y = (scale * (ORIGIN_OFFSET - self.0.y()))
            .floor()
            .clamp(0.0, max) as u32;

        Tile::new(x, y, zoom)
    }

    pub fn to_mercator_pixel(self, zoom: u8, tile_extent: u32) -> Coord<f64> {
        let scale = mercator_pixel_scale(zoom, tile_extent);

        (
            (scale * (self.0.x() + ORIGIN_OFFSET)),
            (scale * (ORIGIN_OFFSET - self.0.y())),
        )
            .into()
    }

    pub fn to_tile_pixel(self, bbox: &BBox, tile_size: i32) -> Coord<f64> {
        let Coord { x, y } = self.0.into();

        let width = bbox.right - bbox.left;
        let height = bbox.top - bbox.bot;

        let px = ((x - bbox.left) / width * tile_size as f64).round();
        let py = ((y - bbox.bot) / height * tile_size as f64).round();

        (px, tile_size as f64 - py).into()
    }
}

impl LngLat {
    const LAT_BOUNDS: Range<f64> = -89.99999..90.0;

    pub fn new(mut x: f64, y: f64) -> LngLat {
        // Out of world bounds, wrap to -180..180
        if !(-180.0..=180.0).contains(&x) {
            x = (x + 180.0).rem_euclid(360.0) - 180.0;
        }

        Self(Point::new(x, y))
    }

    pub fn from_latlng_str(value: &str) -> Result<Self> {
        let parts: Vec<&str> = value.split(',').collect();
        if parts.len() != 2 {
            anyhow::bail!("expected format: latitude,longitude");
        }

        let lat: f64 = parts[0].trim().parse()?;
        let lng: f64 = parts[1].trim().parse()?;
        if !(-90.0..=90.0).contains(&lat) {
            anyhow::bail!("latitude must be between -90 and 90");
        }
        if !(-180.0..=180.0).contains(&lng) {
            anyhow::bail!("longitude must be between -180 and 180");
        }

        Ok(Self((lng, lat).into()))
    }

    pub fn from_mercator_pixel(px: Coord<f64>, zoom: u8, tile_extent: u32) -> Self {
        debug_assert!((1u32 << zoom).checked_mul(tile_extent).is_some());
        let size = ((1u32 << zoom) * tile_extent) as f64;
        let lng = px.x / size * 360.0 - 180.0;
        let lat = (PI * (1.0 - 2.0 * px.y / size)).sinh().atan().to_degrees();
        Self(Point::new(lng, lat))
    }

    pub fn xy(&self) -> Option<WebMercator> {
        const QUARTER_PI: f64 = PI * 0.25;

        if !Self::LAT_BOUNDS.contains(&self.0.y()) {
            return None;
        }

        let x = self.0.x().to_radians();
        let y = (QUARTER_PI + 0.5 * self.0.y().to_radians()).tan().ln();

        Some(Point::new(x * EARTH_RADIUS_METERS, y * EARTH_RADIUS_METERS).into())
    }
}

impl Tile {
    pub fn new(x: u32, y: u32, z: u8) -> Self {
        let num_tiles = 1u32 << z;
        debug_assert!(x < num_tiles);
        debug_assert!(y < num_tiles);

        Self { x, y, z }
    }

    pub fn xy_bounds(&self) -> BBox {
        let num_tiles = (1u64 << self.z) as f64;
        let tile_size = EARTH_CIRCUMFERENCE / num_tiles;

        let left = (self.x as f64 * tile_size) - ORIGIN_OFFSET;
        let top = ORIGIN_OFFSET - (self.y as f64 * tile_size);
        BBox {
            left,
            top,
            bot: top - tile_size,
            right: left + tile_size,
        }
    }

    /// Pre-compute activity masks relevant to this tile.
    pub fn build_mask(&self, masks: &[ActivityMask], tile_extent: i32) -> TileActivityMask {
        let bbox = self.xy_bounds();
        let pixels_per_merc_meter = mercator_pixel_scale(self.z, tile_extent as u32);

        let tile_masks = masks
            .iter()
            .filter_map(|m| {
                let center = LngLat::new(m.lng, m.lat).xy()?;

                // Check if mask intersects this tile.
                let radius = m.radius * center.meter_scale();
                if !bbox.intersects_circle(center.0.x(), center.0.y(), radius) {
                    return None;
                }

                // Masking happens in pixel space
                let center_px = center.to_tile_pixel(&bbox, tile_extent);
                let radius_px = radius * pixels_per_merc_meter;

                // Avoid a sqrt by comparing distance to square of radius.
                let radius_sq = radius_px * radius_px;
                Some((center_px.x as i32, center_px.y as i32, radius_sq as i32))
            })
            .collect();

        TileActivityMask(tile_masks)
    }
}

impl FromStr for Tile {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let parts: Vec<&str> = s.split('/').collect();
        if parts.len() != 3 {
            return Err("invalid tile format");
        }

        let z = parts[0].parse::<u8>().map_err(|_| "invalid z")?;
        let x = parts[1].parse::<u32>().map_err(|_| "invalid x")?;
        let y = parts[2].parse::<u32>().map_err(|_| "invalid y")?;

        Ok(Tile::new(x, y, z))
    }
}

/// x, y, radius_sq
pub struct TileActivityMask(Vec<(i32, i32, i32)>);

impl TileActivityMask {
    /// Check if a point should be hidden (is within any mask).
    #[inline]
    pub fn is_hidden(&self, x: i32, y: i32) -> bool {
        self.0.iter().any(|&(px, py, radius_sq)| {
            let dx = x - px;
            let dy = y - py;
            (dx * dx + dy * dy) <= radius_sq
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    macro_rules! close_enough {
        ( $x:expr, $y:expr, $z:expr ) => {
            assert!(($y - $x).abs() < $z, "{} != {} (within {})", $x, $y, $z);
        };
    }

    #[test]
    fn test_lnglat_wraps_longitude() {
        assert_eq!(LngLat::new(-190.0, 0.0).0.x(), 170.0);
        assert_eq!(LngLat::new(-540.0, 0.0).0.x(), -180.0);
        assert_eq!(LngLat::new(10.0, 0.0).0.x(), 10.0);

        let x = LngLat::new(-1e300, 0.0).0.x();
        assert!((-180.0..180.0).contains(&x), "{x}");
    }

    #[test]
    fn test_xy() {
        // Out of bounds.
        assert!(LngLat::new(0.0, -90.0).xy().is_none());

        let max = ORIGIN_OFFSET;
        let min = -ORIGIN_OFFSET;
        let mid = 0.0;

        let cases = [
            ((0.0, 0.0), (mid, mid)),
            ((-180.0, 0.0), (min, mid)),
            ((180.0, 0.0), (max, mid)),
            ((0.0, 85.051128), (mid, max)),
            ((0.0, -85.051128), (mid, min)),
            // Random points sourced from https://www.maptiler.com/google-maps-coordinates-tile-bounds-projection/#13/-118.24/34.08
            ((-118.256838, 34.052659), (-13164291.0, 4035875.0)),
        ];

        for ((lng, lat), (x, y)) in &cases {
            let p = LngLat::new(*lng, *lat);
            let xy = p.xy().expect("xy");

            // Going to be off by a bit, but is this too much?
            close_enough!(xy.0.x(), *x, 2.0);
            close_enough!(xy.0.y(), *y, 2.0);
        }
    }

    #[test]
    fn test_xy_bounds() {
        // Taken from Mercantile
        let tile = Tile::new(486, 332, 10);
        let bounds = tile.xy_bounds();

        close_enough!(bounds.left, -1017529.7205322663, 0.001);
        close_enough!(bounds.bot, 7005300.768279833, 0.001);
        close_enough!(bounds.right, -978393.962050256, 0.001);
        close_enough!(bounds.top, 7044436.526761846, 0.001);
    }

    #[test]
    fn test_lat_lng_to_tile() {
        let ll: LngLat = Point::new(20.6852, 40.1222).into();
        let xy = ll.xy().expect("xy");
        let tile = xy.tile(9);

        assert_eq!(tile, Tile::new(285, 193, 9));
    }

    #[test]
    fn test_bbox_clipping() {
        let bbox = BBox {
            left: 0.0,
            bot: 0.0,
            right: 10.0,
            top: 10.0,
        };

        // Completely within
        let clipped = bbox.clip_line(&Point::new(1.0, 1.0).into(), &Point::new(9.0, 9.0).into());
        assert_eq!(
            clipped,
            Some((Point::new(1.0, 1.0).into(), Point::new(9.0, 9.0).into()))
        );

        // No intersection
        let outside_cases = &[((-1.0, 0.0), (-1.0, 11.0)), ((0.0, -1.0), (11.0, -1.0))];
        for ((x0, y0), (x1, y1)) in outside_cases {
            let clipped =
                bbox.clip_line(&Point::new(*x0, *y0).into(), &Point::new(*x1, *y1).into());
            assert_eq!(clipped, None);
        }

        // Outside horizontal
        let clipped = bbox.clip_line(&Point::new(-1.0, 5.0).into(), &Point::new(11.0, 5.0).into());
        assert_eq!(
            clipped,
            Some((Point::new(0.0, 5.0).into(), Point::new(10.0, 5.0).into()))
        );

        // Outside vertical
        let clipped = bbox.clip_line(&Point::new(5.0, -1.0).into(), &Point::new(5.0, 11.0).into());
        assert_eq!(
            clipped,
            Some((Point::new(5.0, 0.0).into(), Point::new(5.0, 10.0).into()))
        );

        // Outside diagonal
        let clipped = bbox.clip_line(
            &Point::new(-1.0, -1.0).into(),
            &Point::new(11.0, 11.0).into(),
        );
        assert_eq!(
            clipped,
            Some((Point::new(0.0, 0.0).into(), Point::new(10.0, 10.0).into()))
        );

        // Shallow slope (0.5) crossing left and right edges
        let clipped = bbox.clip_line(&Point::new(-2.0, 1.0).into(), &Point::new(12.0, 8.0).into());
        assert_eq!(
            clipped,
            Some((Point::new(0.0, 2.0).into(), Point::new(10.0, 7.0).into()))
        );

        // Steep slope (5) crossing bottom and top edges, reversed direction
        let (start, end) = bbox
            .clip_line(&Point::new(6.0, 16.0).into(), &Point::new(2.0, -4.0).into())
            .unwrap();
        close_enough!(start.0.x(), 4.8, 1e-9);
        close_enough!(start.0.y(), 10.0, 1e-9);
        close_enough!(end.0.x(), 2.8, 1e-9);
        close_enough!(end.0.y(), 0.0, 1e-9);

        // One endpoint inside, exiting through the right edge
        let clipped = bbox.clip_line(&Point::new(5.0, 5.0).into(), &Point::new(15.0, 7.0).into());
        assert_eq!(
            clipped,
            Some((Point::new(5.0, 5.0).into(), Point::new(10.0, 6.0).into()))
        );

        // Endpoints in different outside regions, line passes beyond the corner
        let clipped = bbox.clip_line(&Point::new(-4.0, 8.0).into(), &Point::new(4.0, 16.0).into());
        assert_eq!(clipped, None);
    }

    // Reference values from the mercantile README:
    //   mercantile.bounds(486, 332, 10)
    //   mercantile.children(mercantile.parent(486, 332, 10))
    #[test]
    fn test_tile_bounds_at_higher_zoom() {
        let bounds = TileBounds::from(10, &Tile::new(243, 166, 9));
        assert_eq!(
            (bounds.z, bounds.xmin, bounds.ymin, bounds.xmax, bounds.ymax),
            (10, 486, 332, 488, 334)
        );
    }

    #[test]
    fn test_from_mercator_pixel() {
        let nw_px = (486.0 * 256.0, 332.0 * 256.0).into();
        let nw = LngLat::from_mercator_pixel(nw_px, 10, 256);
        close_enough!(nw.0.x(), -9.140625, 1e-9);
        close_enough!(nw.0.y(), 53.33087298301705, 1e-9);

        let se = LngLat::from_mercator_pixel((487.0 * 256.0, 333.0 * 256.0).into(), 10, 256);
        close_enough!(se.0.x(), -8.7890625, 1e-9);
        close_enough!(se.0.y(), 53.12040528310657, 1e-9);

        // Larger tile extent at a lower zoom covers the same pixel grid
        let nw_4096 = LngLat::from_mercator_pixel(nw_px, 6, 4096);
        close_enough!(nw_4096.0.x(), nw.0.x(), 1e-9);
        close_enough!(nw_4096.0.y(), nw.0.y(), 1e-9);
    }

    // Worked example from https://wiki.openstreetmap.org/wiki/Slippy_map_tilenames
    // (Hachiko Statue, zoom 18): xtile = 232798.930207, ytile = 103246.410442
    #[test]
    fn test_mercator_pixel_round_trip() {
        let (lng, lat) = (139.7006793, 35.6590699);
        let (xtile, ytile) = (232798.930207, 103246.410442);

        let xy = LngLat::new(lng, lat).xy().unwrap();
        assert_eq!(xy.tile(18), Tile::new(232798, 103246, 18));

        let px = xy.to_mercator_pixel(18, 256);
        close_enough!(px.x / 256.0, xtile, 1e-5);
        close_enough!(px.y / 256.0, ytile, 1e-5);

        let ll = LngLat::from_mercator_pixel((xtile * 256.0, ytile * 256.0).into(), 18, 256);
        close_enough!(ll.0.x(), lng, 1e-6);
        close_enough!(ll.0.y(), lat, 1e-6);
    }

    #[test]
    fn test_tile_clamps_to_world_bounds() {
        let xy = WebMercator(Point::new(ORIGIN_OFFSET + 1.0, -ORIGIN_OFFSET - 1.0));
        assert_eq!(xy.tile(2), Tile::new(3, 3, 2));
    }

    // EPSG:3857 bounds are +/- 20037508.342789244 in both axes
    #[test]
    fn test_viewport_dimensions() {
        let world = WebMercatorViewport::from_str("-180,-85.0511287798,180,85.0511287798").unwrap();
        close_enough!(world.width(), 2.0 * 20037508.342789244, 1e-3);
        close_enough!(world.height(), 2.0 * 20037508.342789244, 1e-3);

        let tile_bounds = Tile::new(486, 332, 10).xy_bounds();
        let viewport = WebMercatorViewport::from_str(
            "-9.140625,53.12040528310657,-8.7890625,53.33087298301705",
        )
        .unwrap();
        close_enough!(viewport.width(), tile_bounds.right - tile_bounds.left, 1e-3);
        close_enough!(viewport.height(), tile_bounds.top - tile_bounds.bot, 1e-3);
    }

    #[test]
    fn test_mask_hides_point_in_zone() {
        let tile_size = 4096;

        let mask = ActivityMask {
            name: "test".to_string(),
            lat: 52.528125,
            lng: 13.3643882,
            radius: 15000.0,
        };

        // Point inside the circle
        let masked_pt = LngLat::new(mask.lng, mask.lat).xy().unwrap();

        let tile = masked_pt.tile(10);
        let tile_mask = tile.build_mask(&[mask], tile_size);

        let Coord { x, y } = masked_pt.to_tile_pixel(&tile.xy_bounds(), tile_size);

        assert!(
            tile_mask.is_hidden(x as i32, y as i32),
            "point inside zone should be hidden"
        );
    }

    #[test]
    fn test_mask_allows_point_outside_zone() {
        let zone = ActivityMask {
            name: "test".to_string(),
            lat: 52.528125,
            lng: 13.3643882,
            radius: 15000.0,
        };

        // Point outside the circle
        let unmasked_pt = LngLat::new(13.8221594, 52.6044458).xy().unwrap();

        let tile = unmasked_pt.tile(10);
        let tile_extent = 4096;

        let tile_mask = tile.build_mask(&[zone], tile_extent);

        // Filter may or may not exist for this tile, but if it does, the point
        // should not be hidden
        let Coord { x, y } = unmasked_pt.to_tile_pixel(&tile.xy_bounds(), tile_extent);
        assert!(
            !tile_mask.is_hidden(x as i32, y as i32),
            "point outside zone should not be hidden"
        );
    }

    #[test]
    fn test_mask_crosses_tile_boundary() {
        // 15km radius - should span multiple tiles
        let mask = ActivityMask {
            name: "test".to_string(),
            lat: 52.528125,
            lng: 13.3643882,
            radius: 15000.0,
        };

        let zoom_level = 14;
        let tile_extent = 4096;
        let tile = LngLat::new(mask.lng, mask.lat)
            .xy()
            .unwrap()
            .tile(zoom_level);

        let adjacent_tiles = [
            Tile::new(tile.x + 1, tile.y, zoom_level),
            Tile::new(tile.x - 1, tile.y, zoom_level),
            Tile::new(tile.x, tile.y + 1, zoom_level),
            Tile::new(tile.x, tile.y - 1, zoom_level),
        ];

        for tile in adjacent_tiles.iter() {
            let tile_mask = tile.build_mask(std::slice::from_ref(&mask), tile_extent);
            assert!(
                !tile_mask.0.is_empty(),
                "mask should spill into adjacent tile: {:?}",
                tile
            );
        }
    }

    #[test]
    fn test_bbox_intersects_circle() {
        let bbox = BBox {
            left: 0.0,
            bot: 0.0,
            right: 10.0,
            top: 10.0,
        };

        // Circle center inside bbox
        assert!(bbox.intersects_circle(5.0, 5.0, 1.0));
        assert!(bbox.intersects_circle(5.0, 5.0, 100.0));

        // Circle completely outside, no intersection
        assert!(!bbox.intersects_circle(20.0, 20.0, 5.0));
        assert!(!bbox.intersects_circle(-10.0, 5.0, 5.0));
        assert!(!bbox.intersects_circle(5.0, -10.0, 5.0));

        // Circle center outside but overlaps bbox
        assert!(bbox.intersects_circle(-5.0, 5.0, 10.0)); // Left side
        assert!(bbox.intersects_circle(15.0, 5.0, 10.0)); // Right side
        assert!(bbox.intersects_circle(5.0, -5.0, 10.0)); // Bottom
        assert!(bbox.intersects_circle(5.0, 15.0, 10.0)); // Top

        // Circle touches corner exactly (diagonal distance)
        // Distance from (-5, -5) to corner (0, 0) is sqrt(50) ≈ 7.07
        assert!(!bbox.intersects_circle(-5.0, -5.0, 7.0));

        // All four corners
        assert!(bbox.intersects_circle(-5.0, -5.0, 7.1)); // Bottom-left
        assert!(bbox.intersects_circle(15.0, -5.0, 7.1)); // Bottom-right
        assert!(bbox.intersects_circle(-5.0, 15.0, 7.1)); // Top-left
        assert!(bbox.intersects_circle(15.0, 15.0, 7.1)); // Top-right

        // Circle tangent to edge (just touching)
        assert!(bbox.intersects_circle(-5.0, 5.0, 5.0)); // Left edge
        assert!(bbox.intersects_circle(15.0, 5.0, 5.0)); // Right edge
        assert!(bbox.intersects_circle(5.0, -5.0, 5.0)); // Bottom edge
        assert!(bbox.intersects_circle(5.0, 15.0, 5.0)); // Top edge
    }

    // `meter_scale` takes a shortcut by not converting to latitude in radians
    // first, ensure it's equivalent.
    #[test]
    fn test_meter_scale() {
        for lat in [0.0, 45.0, 52.52, 60.0, 85.0] {
            let pt = LngLat::new(0.0, lat).xy().unwrap();
            close_enough!(pt.meter_scale(), 1.0 / lat.to_radians().cos(), 1e-9);
        }
    }

    #[test]
    fn test_mask_radius_is_ground_meters() {
        let tile_extent = 4096;
        let mask = ActivityMask {
            name: "test".to_string(),
            lat: 52.52,
            lng: 13.405,
            radius: 2000.0,
        };

        let tile = LngLat::new(mask.lng, mask.lat).xy().unwrap().tile(8);
        let bbox = tile.xy_bounds();
        let tile_mask = tile.build_mask(std::slice::from_ref(&mask), tile_extent);

        let is_hidden_at_dist = |meters: f64| {
            let meters_per_deg = EARTH_CIRCUMFERENCE / 360.0 * mask.lat.to_radians().cos();
            let lng = mask.lng + (meters / meters_per_deg);
            let Coord { x, y } = LngLat::new(lng, mask.lat)
                .xy()
                .unwrap()
                .to_tile_pixel(&bbox, tile_extent);

            tile_mask.is_hidden(x as i32, y as i32)
        };

        assert!(
            is_hidden_at_dist(0.9 * mask.radius),
            "inside radius should be hidden"
        );
        assert!(
            !is_hidden_at_dist(1.1 * mask.radius),
            "outside radius should be visible"
        );
    }

    #[test]
    fn test_viewport_wraps_longitudes_onto_real_world() {
        let wrapped = WebMercatorViewport::from_str("343.0,34.0,394.0,53.0").unwrap();
        let expected = WebMercatorViewport::from_str("-17.0,34.0,34.0,53.0").unwrap();

        close_enough!(wrapped.sw.0.x(), expected.sw.0.x(), 1e-3);
        close_enough!(wrapped.ne.0.x(), expected.ne.0.x(), 1e-3);
        close_enough!(wrapped.sw.0.y(), expected.sw.0.y(), 1e-3);
        close_enough!(wrapped.ne.0.y(), expected.ne.0.y(), 1e-3);
    }
}
