use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::mpsc;

use anyhow::{Context, Result, anyhow};
use csv::StringRecord;
use fitparser::de::{DecodeOption, FitObject, FitStreamProcessor};
use fitparser::profile::MesgNum;
use flate2::read::GzDecoder;
use geo::{Distance, Euclidean, Haversine, MapCoords, Simplify};
use geo_types::{LineString, MultiLineString, Point};
use rayon::iter::{ParallelBridge, ParallelIterator};
use rusqlite::params;
use time::{OffsetDateTime, UtcOffset};
use walkdir::WalkDir;

use crate::db;
use crate::db::{Config, Database, encode_line};
use crate::tile::{BBox, LngLat, Tile, WebMercator};
use crate::track_stats::{PAUSE_THRESHOLD_SECS, TrackPoint, TrackStats};

struct TileClipper {
    zoom: u8,
    tile_extent: i32,
    current: Option<(Tile, BBox)>,
    has_active_segment: bool,
    lines: Vec<(Tile, LineString<f64>)>,
}

impl TileClipper {
    fn new(zoom: u8, tile_extent: i32) -> Self {
        Self {
            zoom,
            tile_extent,
            lines: Vec::new(),
            current: None,
            has_active_segment: false,
        }
    }

    fn bounding_tile(&self, pt: &WebMercator) -> (Tile, BBox) {
        let tile = pt.tile(self.zoom);
        let bbox = tile.xy_bounds();
        (tile, bbox)
    }

    fn add_line_segment(&mut self, start: WebMercator, end: WebMercator) {
        let (tile, bbox) = match self.current {
            Some(pair) => pair,
            None => {
                let pair = self.bounding_tile(&start);
                self.current = Some(pair);
                pair
            }
        };

        match bbox.clip_line(&start, &end) {
            // [start, end] doesn't intersect with the current tile at all, reposition it.
            None => {
                self.finish_segment();
                self.current = Some(self.bounding_tile(&start));
            }

            // [start, end] is at least partially contained within the current tile.
            Some((a, b)) => {
                let extent = self.tile_extent;
                if !self.has_active_segment {
                    let start = LineString::new(vec![a.to_tile_pixel(&bbox, extent)]);
                    self.lines.push((tile, start));
                    self.has_active_segment = true;
                }

                let (_, line) = self.lines.last_mut().unwrap();
                line.0.push(b.to_tile_pixel(&bbox, extent));

                // If we've modified the end point, we've left the current tile.
                if b != end {
                    self.finish_segment();

                    let (next_tile, next_bbox) = self.bounding_tile(&end);
                    if next_tile != tile {
                        self.current = Some((next_tile, next_bbox));
                        self.add_line_segment(b, end);
                    }
                }
            }
        }
    }

    fn finish_segment(&mut self) {
        self.has_active_segment = false;
        self.current = None;
    }
}

pub struct ClippedTiles(Vec<TileClipper>);

impl ClippedTiles {
    pub fn iter(&self) -> impl Iterator<Item = &(Tile, LineString<f64>)> {
        self.0.iter().flat_map(|clip| &clip.lines)
    }
}

#[derive(Clone)]
pub struct RawActivity {
    pub title: Option<String>,
    pub start_time: Option<OffsetDateTime>,
    pub tracks: MultiLineString,
    pub properties: HashMap<String, serde_json::Value>,
}

/// How far apart two points can be (meters) before we consider them to be a
/// separate line segment.
pub const MAX_POINT_DISTANCE: f64 = 5000.0;

/// A run of points that stays within this many meters of its first point for
/// at least `PAUSE_THRESHOLD_SECS` of recording (pauses don't count) is GPS
/// drift from standing still indoors, etc. and gets collapsed to that first
/// point.
const STATIONARY_RADIUS_METERS: f64 = 25.0;

/// Lines with untimed points are left as is.
fn remove_gps_jitter(line: &mut Vec<TrackPoint>) {
    let Some(timestamps) = line
        .iter()
        .map(|pt| pt.timestamp)
        .collect::<Option<Vec<_>>>()
    else {
        return;
    };

    let mut keep = vec![true; line.len()];
    let mut start = 0;
    while start < line.len() {
        let mut end = start + 1;
        let mut moving_secs = 0;
        while end < line.len()
            && Haversine.distance(line[start].point, line[end].point) <= STATIONARY_RADIUS_METERS
        {
            let gap_secs = timestamps[end] - timestamps[end - 1];
            if gap_secs <= PAUSE_THRESHOLD_SECS {
                moving_secs += gap_secs;
            }
            end += 1;
        }
        if moving_secs >= PAUSE_THRESHOLD_SECS {
            keep[start + 1..end].fill(false);
            start = end;
        } else {
            start += 1;
        }
    }
    let mut keep = keep.into_iter();
    line.retain(|_| keep.next().unwrap());
}

impl RawActivity {
    pub fn clip_to_tiles(
        &self,
        db::Config {
            zoom_levels,
            trim_dist,
            tile_extent,
            ..
        }: &db::Config,
    ) -> ClippedTiles {
        let mut clippers: Vec<_> = zoom_levels
            .iter()
            .map(|z| TileClipper::new(*z, *tile_extent as i32))
            .collect();

        for line in self.tracks.iter() {
            let points: Vec<_> = line
                .points()
                .map(LngLat::from)
                .filter_map(|pt| pt.xy())
                .collect();

            if points.len() < 2 {
                continue;
            }

            let first = &points[0].0;
            let last = &points[points.len() - 1].0;

            let scale = points[0].meter_scale();
            let trim_dist = *trim_dist * scale;
            let max_point_distance = MAX_POINT_DISTANCE * scale;

            // Find points which are >= trim_dist away from start/end
            let start_idx = points
                .iter()
                .enumerate()
                .find(|(_, pt)| Euclidean.distance(pt.0, *first) >= trim_dist)
                .map(|(i, _)| i);

            let end_idx = points
                .iter()
                .rev()
                .enumerate()
                .find(|(_, pt)| Euclidean.distance(pt.0, *last) >= trim_dist)
                .map(|(i, _)| points.len() - 1 - i);

            if let Some((i, j)) = start_idx.zip(end_idx) {
                if i >= j {
                    continue;
                }

                let mut pairs = points[i..=j].windows(2);
                while let Some(&[p0, p1]) = pairs.next() {
                    // Skip over large jumps
                    let len = Euclidean.distance(p0.0, p1.0);
                    if len > max_point_distance {
                        // End lines here so they don't bridge the gap
                        for clip in clippers.iter_mut() {
                            clip.finish_segment();
                        }
                        continue;
                    }

                    for clip in clippers.iter_mut() {
                        clip.add_line_segment(p0, p1);
                    }
                }

                for clip in clippers.iter_mut() {
                    clip.finish_segment();
                }
            }
        }

        ClippedTiles(clippers)
    }
}

#[derive(Debug)]
pub enum MediaType {
    Gpx,
    Fit,
    Tcx,
}

#[derive(Debug)]
pub enum Compression {
    None,
    Gzip,
}

pub fn read<R>(rdr: R, kind: MediaType, comp: Compression) -> Result<Option<RawActivity>>
where
    R: Read + 'static,
{
    let mut reader: BufReader<Box<dyn Read>> = BufReader::new(match comp {
        Compression::None => Box::new(rdr),
        Compression::Gzip => Box::new(GzDecoder::new(rdr)),
    });

    match kind {
        MediaType::Gpx => parse_gpx(&mut reader),
        MediaType::Fit => parse_fit(&mut reader),
        MediaType::Tcx => parse_tcx(&mut reader),
    }
}

pub fn read_file(p: &Path) -> Result<Option<RawActivity>> {
    let Some(file_name) = p.file_name().and_then(|f| f.to_str()) else {
        return Err(anyhow!("no file name"));
    };

    let Some((media_type, comp)) = get_file_type(file_name) else {
        // Just skip over unsupported file types.
        return Ok(None);
    };

    let file = File::open(p)?;
    read(file, media_type, comp)
}

// Not an exhaustive list, but the most obvious of the FIT "sub_sports" which it
// doesn't make sense to include in a heatmap.
const FIT_VIRTUAL_SPORTS: [&str; 4] = [
    "virtual_activity",
    "indoor_cycling",
    "indoor_rowing",
    "indoor_running",
];

fn parse_fit<R: Read>(reader: &mut R) -> Result<Option<RawActivity>> {
    const SCALE_FACTOR: f64 = (1u64 << 32) as f64 / 360.0;

    let mut fit_stream = FitStreamProcessor::new();
    fit_stream.add_option(DecodeOption::SkipDataCrcValidation);
    fit_stream.add_option(DecodeOption::SkipHeaderCrcValidation);

    let mut buffer = Vec::new();
    reader.read_to_end(&mut buffer)?;
    let mut input = buffer.as_slice();

    let mut properties = HashMap::new();
    let mut start_time = None;
    let mut track_points = vec![];

    while !input.is_empty() {
        let (rest, obj) = fit_stream.deserialize_next(input)?;
        input = rest;

        let msg = match obj {
            FitObject::DataMessage(message) => message,

            // Reset accumulator/definition state between chained FIT files.
            FitObject::Crc(_) => {
                fit_stream.reset();
                continue;
            }

            FitObject::Header(_) | FitObject::DefinitionMessage(_) => continue,
        };

        let data = fit_stream.decode_message(msg)?;
        match data.kind() {
            // There's one FileId block per file and one or more sessions.
            // Currently not really supporting the concept of multi-session
            // files, so don't try to be clever with parsing.
            MesgNum::FileId | MesgNum::Session => {
                for f in data.into_vec().into_iter() {
                    match f.name() {
                        "sub_sport" => {
                            // Skip over virtual activity types
                            if let fitparser::Value::String(ty) = f.value()
                                && FIT_VIRTUAL_SPORTS.contains(&ty.as_str())
                            {
                                return Ok(None);
                            }
                        }

                        "start_time" => {
                            let fitparser::Value::Timestamp(ts) = f.value() else {
                                continue;
                            };
                            start_time = Some(ts.timestamp());
                        }

                        key if key.starts_with("unknown_field_") => {
                            // Skip anything the fitparser library doesn't know
                            // about.
                        }

                        // Blindly stuff the remaining attributes into properties
                        key => {
                            properties.insert(key.to_owned(), serde_json::to_value(f.value())?);
                        }
                    }
                }
            }
            MesgNum::Record => {
                let mut lat: Option<i64> = None;
                let mut lng: Option<i64> = None;
                let mut elevation: Option<f64> = None;
                let mut timestamp: Option<i64> = None;

                for f in data.into_vec().into_iter() {
                    match f.name() {
                        "position_lat" => lat = f.value().try_into().ok(),
                        "position_long" => lng = f.value().try_into().ok(),
                        // Prefer enhanced_altitude over altitude
                        "altitude" if elevation.is_none() => {
                            elevation = f.into_value().try_into().ok()
                        }
                        "enhanced_altitude" => elevation = f.into_value().try_into().ok(),
                        "timestamp" => {
                            timestamp = f.value().try_into().ok();
                            if timestamp.is_some() && start_time.is_none() {
                                start_time = timestamp;
                            }
                        }
                        _ => {}
                    }
                }

                if let (Some(lat), Some(lng)) = (lat, lng) {
                    let pt = Point::new(lng as f64, lat as f64) / SCALE_FACTOR;
                    track_points.push(TrackPoint {
                        point: pt,
                        elevation,
                        timestamp,
                    });
                }
            }
            _ => {}
        }
    }

    if track_points.is_empty() {
        return Ok(None);
    }

    let stats = TrackStats::from_points(&track_points);
    stats.merge_into(&mut properties);

    remove_gps_jitter(&mut track_points);
    let line: Vec<_> = track_points.iter().map(|pt| pt.point).collect();
    Ok(Some(RawActivity {
        properties,
        title: None,
        start_time: start_time.map(|ts| OffsetDateTime::from_unix_timestamp(ts).unwrap()),
        tracks: MultiLineString::from(line),
    }))
}

fn parse_gpx<R: Read>(reader: &mut R) -> Result<Option<RawActivity>> {
    let gpx = gpx::read(reader)?;

    // Just take the first track (generally the only one).
    let Some(track) = gpx.tracks.first() else {
        return Ok(None);
    };

    let mut properties = HashMap::new();

    if let Some(ref ty) = track.type_ {
        // Skip virtual activities. <type> is free form, so this won't be exhaustive.
        if ty.starts_with("Virtual") {
            return Ok(None);
        }

        properties.insert(
            "activity_type".to_owned(),
            serde_json::Value::String(ty.to_owned()),
        );
    }

    let start_time = gpx.metadata.and_then(|m| m.time).map(OffsetDateTime::from);

    let mut track_points = vec![];
    let mut lines = vec![];

    for segment in &track.segments {
        let mut line = vec![];
        for pt in &segment.points {
            line.push(TrackPoint {
                point: pt.point(),
                elevation: pt.elevation,
                timestamp: pt
                    .time
                    .map(OffsetDateTime::from)
                    .map(OffsetDateTime::unix_timestamp),
            });
        }
        track_points.extend(line.clone());
        remove_gps_jitter(&mut line);

        if !line.is_empty() {
            lines.push(line.iter().map(|pt| pt.point).collect());
        }
    }

    if track_points.is_empty() {
        return Ok(None);
    }

    let stats = TrackStats::from_points(&track_points);
    stats.merge_into(&mut properties);

    Ok(Some(RawActivity {
        start_time,
        properties,
        title: track.name.clone(),
        tracks: MultiLineString::new(lines),
    }))
}

// FIXME: this is a mess
fn parse_tcx<R: Read>(reader: &mut BufReader<R>) -> Result<Option<RawActivity>> {
    // For some reason all my TCX files start with a bunch of spaces?
    reader.fill_buf()?;
    while let Some(&b' ') = reader.buffer().first() {
        reader.consume(1);
    }

    let tcx = tcx::read(reader)?;
    let Some(activities) = tcx.activities.map(|it| it.activities) else {
        return Ok(None);
    };

    let Some(activity) = activities.first() else {
        return Ok(None);
    };

    let start_time = activity
        .laps
        .first()
        .and_then(|lap| lap.tracks.first())
        .and_then(|track| track.trackpoints.first())
        .map(|pt| OffsetDateTime::from_unix_timestamp(pt.time.timestamp()).unwrap());

    let mut track_points = vec![];
    let mut lines = vec![];

    for lap in &activity.laps {
        for track in &lap.tracks {
            let mut line = vec![];
            for pt in &track.trackpoints {
                let Some(pos) = pt.position.as_ref() else {
                    continue;
                };

                line.push(TrackPoint {
                    point: Point::new(pos.longitude, pos.latitude),
                    elevation: pt.altitude_meters,
                    timestamp: Some(pt.time.timestamp()),
                });
            }
            track_points.extend(line.clone());
            remove_gps_jitter(&mut line);

            if !line.is_empty() {
                lines.push(line.iter().map(|pt| pt.point).collect());
            }
        }
    }

    if lines.is_empty() {
        return Ok(None);
    }

    let mut properties = HashMap::new();
    let stats = TrackStats::from_points(&track_points);
    stats.merge_into(&mut properties);

    Ok(Some(RawActivity {
        start_time,
        tracks: MultiLineString::new(lines),
        title: None,
        properties,
    }))
}

/// Allows us to treat `bar.gpx.gz` the same as `bar.gpx`.
pub fn get_file_type(file_name: &str) -> Option<(MediaType, Compression)> {
    let mut exts = file_name.rsplit('.');

    let (comp, ext) = match exts.next()? {
        "gz" => (Compression::Gzip, exts.next()?),
        ext => (Compression::None, ext),
    };

    match ext {
        "gpx" => Some((MediaType::Gpx, comp)),
        "fit" => Some((MediaType::Fit, comp)),
        "tcx" => Some((MediaType::Tcx, comp)),
        _ => None,
    }
}

pub fn upsert(
    conn: &mut rusqlite::Connection,
    name: &str,
    mut activity: RawActivity,
    config: &db::Config,
) -> Result<i64> {
    let tx = conn.transaction()?;

    // Round floats in a JSON value to reduce storage precision noise
    for val in activity.properties.values_mut() {
        if let Some(n) = val.as_f64()
            && !val.is_i64()
            && !val.is_u64()
        {
            let mult = 10_000.0;
            *val = ((n * mult).round() / mult).into();
        }
    }

    let activity_id: i64 = tx.query_row(
        "\
        INSERT INTO activities (file, title, start_time, properties, created_at) \
        VALUES (?, ?, ?, JSONB(?), ?) \
        ON CONFLICT (file) DO UPDATE SET \
            title = excluded.title \
            , start_time = excluded.start_time \
            , properties = excluded.properties \
            , created_at = excluded.created_at \
        RETURNING id",
        params![
            name,
            activity.title,
            // Stored as TEXT and filtered lexically, so offsets must be uniform.
            activity.start_time.map(|t| t.to_offset(UtcOffset::UTC)),
            serde_json::to_string(&activity.properties)?,
            OffsetDateTime::now_utc(),
        ],
        |row| row.get(0),
    )?;

    // Clean up any existing tiles if we're replacing an existing activity ID
    tx.execute(
        "DELETE FROM activity_tiles WHERE activity_id = ?",
        params![activity_id],
    )?;

    let mut insert_tile = tx.prepare_cached(
        "\
        INSERT INTO activity_tiles (activity_id, z, x, y, coords) \
        VALUES (?, ?, ?, ?, ?)",
    )?;

    let tile_size = config.tile_extent as f64;
    for (tile, line) in activity.clip_to_tiles(config).iter() {
        // Have to type-dance a bit because geo::Simplify requires f64
        let simplified_line = line
            .map_coords(|c| {
                // For reasons I cannot remember, we store tile activity data
                // with inverted Y coordinates from the pixel data.
                let flip_y = tile_size - c.y;
                (c.x, flip_y).into()
            })
            .simplify(4.0);

        let coords = encode_line(&simplified_line)?;
        insert_tile.insert(params![activity_id, tile.z, tile.x, tile.y, coords])?;
    }

    drop(insert_tile);
    tx.commit()?;

    Ok(activity_id)
}

pub struct PropertySource {
    base_dir: PathBuf,
    path_props: HashMap<PathBuf, HashMap<String, serde_json::Value>>,
}

impl Default for PropertySource {
    fn default() -> Self {
        Self {
            base_dir: PathBuf::new(),
            path_props: HashMap::new(),
        }
    }
}

impl PropertySource {
    pub fn from_csv(csv_path: &Path) -> Result<Self> {
        const JOIN_COL: &str = "filename";

        let base_dir = csv_path.parent().unwrap_or(Path::new("/")).canonicalize()?;

        let mut rdr = csv::Reader::from_path(csv_path)?;
        let mut path_props = HashMap::new();

        // Normalize header naming
        let headers = StringRecord::from_iter(
            rdr.headers()?
                .iter()
                .map(|hdr| hdr.to_lowercase().replace(' ', "_")),
        );
        rdr.set_headers(headers);

        for row in rdr.deserialize() {
            let mut row: HashMap<String, String> = row?;

            // Only keep the non-empty keys
            row.retain(|_k, v| !v.trim().is_empty());

            // TODO: report error if this is missing
            let Some(filename) = row.remove(JOIN_COL) else {
                tracing::warn!(?row, "missing {JOIN_COL} column");
                continue;
            };

            let json_props = row
                .into_iter()
                .map(|(k, v)| {
                    let val =
                        serde_json::Value::from_str(&v).unwrap_or(serde_json::Value::String(v));
                    (k, val)
                })
                .collect();

            path_props.insert(PathBuf::from(filename), json_props);
        }

        Ok(Self {
            base_dir,
            path_props,
        })
    }

    fn file_key(&self, path: &Path) -> Option<String> {
        // When we're importing from a Strava activity export, normalize the
        // file names so that we can de-dupe imports more effectively later (via
        // API or some such).
        if let Some(id) = self.strava_activity_id(path) {
            return Some(format!("strava:{id}"));
        }

        Some(path.to_str()?.to_owned())
    }

    fn lookup_props(&self, path: &Path) -> Option<&HashMap<String, serde_json::Value>> {
        // Convert /../../export/activities/file.gpx => activities/file.gpx
        let basename = path.strip_prefix(&self.base_dir).ok()?;
        self.path_props.get(basename)
    }

    /// Check if metadata structure matches Strava activity export format and
    /// return the `Activity ID` if so.
    fn strava_activity_id(&self, path: &Path) -> Option<String> {
        const STRAVA_ACTIVITY_ID_COL: &str = "activity_id";

        let props = self.lookup_props(path)?;
        match props.get(STRAVA_ACTIVITY_ID_COL)? {
            serde_json::Value::Number(n) => Some(n.to_string()),
            serde_json::Value::String(s) => Some(s.clone()),
            _ => None,
        }
    }

    /// Merge properties from the attribute source into the activity.
    fn enrich(&self, path: &Path, activity: &mut RawActivity) {
        let Some(props) = self.lookup_props(path) else {
            // We'll get here if there are activities in the import directory which don't have
            // a corresponding line in the metadata file.
            return;
        };

        for (k, v) in props {
            activity.properties.insert(k.clone(), v.clone());
        }
    }
}

/// The set of `file` keys already stored, used to skip re-importing activities.
pub fn known_files(conn: &rusqlite::Connection) -> Result<HashSet<String>> {
    let files = conn
        .prepare(
            "\
            SELECT DISTINCT file FROM activities
            UNION

            -- Also try to dedupe Garmin activities imported via intervals.icu
            SELECT DISTINCT 'garmin:' || (properties ->> 'external_id')
            FROM activities
            WHERE file LIKE 'intervals_icu:%'
              AND properties ->> 'source' = 'GARMIN_CONNECT'
            ",
        )?
        .query_map([], |row| row.get(0))?
        .filter_map(|n| n.ok())
        .collect();
    Ok(files)
}

pub fn import_path(
    path: &Path,
    db: &Database,
    config: &Config,
    prop_source: &PropertySource,
) -> Result<()> {
    let mut conn = db.connection()?;

    // Skip any files that are already in the database.
    let known_files = known_files(&conn)?;

    tracing::info!(
        path = ?path,
        count_known_files = known_files.len(),
        "starting activity import"
    );

    let imported = AtomicU32::new(0);
    let skipped = AtomicU32::new(0);
    let failed = AtomicU32::new(0);

    let (tx, rx) = mpsc::sync_channel::<(String, RawActivity)>(64);

    // Read activity files in parallel, but write to DB sequentially to avoid
    // lock contention.
    std::thread::scope(|scope| {
        let write_thread = scope.spawn(|| -> Result<()> {
            for (file_key, activity) in rx {
                upsert(&mut conn, &file_key, activity, config)
                    .with_context(|| format!("failed to import {file_key}"))?;

                imported.fetch_add(1, Ordering::Relaxed);
            }
            Ok(())
        });

        let read_result = WalkDir::new(path)
            .into_iter()
            .par_bridge()
            .filter_map(|dir| {
                let dir = dir.ok()?;
                if !dir.file_type().is_file() {
                    return None;
                }

                let path = dir.path();

                let file_key = prop_source.file_key(path)?;
                if !known_files.contains(&file_key) {
                    Some((path.to_owned(), file_key))
                } else {
                    tracing::debug!(?path, "skipping, already imported");
                    skipped.fetch_add(1, Ordering::Relaxed);
                    None
                }
            })
            .filter_map(|(path, file_key)| {
                let activity = read_file(&path)
                    .inspect_err(|err| {
                        tracing::error!(?path, ?err, "failed to read activity");
                        failed.fetch_add(1, Ordering::Relaxed);
                    })
                    .inspect(|activity| {
                        if activity.is_none() {
                            tracing::debug!(?path, "skipping, no track data");
                            skipped.fetch_add(1, Ordering::Relaxed);
                        }
                    })
                    .ok()??;

                Some((path, file_key, activity))
            })
            .try_for_each_with(tx, |tx, (path, file_key, mut activity)| {
                tracing::debug!(?path, "importing activity");

                // Merge with activity properties
                prop_source.enrich(&path, &mut activity);

                tx.send((file_key, activity))
                    .map_err(|_| anyhow!("DB writer finished before activity reader"))
            });

        let write_result = write_thread.join().expect("db writer thread panicked");
        write_result.and(read_result)
    })?;

    // Update table statistics post-import
    conn.execute_batch("ANALYZE;")?;

    tracing::info!(
        ?imported,
        ?skipped,
        ?failed,
        "finished import from {:?}",
        path
    );

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tile::EARTH_CIRCUMFERENCE;

    fn test_activity(coords: Vec<(f64, f64)>) -> RawActivity {
        RawActivity {
            title: None,
            start_time: None,
            properties: HashMap::new(),
            tracks: MultiLineString::from(LineString::from(coords)),
        }
    }

    #[test]
    fn test_clip_splits_lines_at_large_jumps() {
        let config = db::Config {
            zoom_levels: vec![8, 16],
            trim_dist: 0.0,
            ..db::Config::default()
        };

        let activity = test_activity(vec![
            (13.4001, 52.5201),
            (13.4002, 52.5202),
            (13.6001, 52.5201),
            (13.6002, 52.5202),
        ]);

        let clipped = activity.clip_to_tiles(&config);
        for z in config.zoom_levels {
            let lines: Vec<_> = clipped
                .iter()
                .filter(|(tile, _)| tile.z == z)
                .map(|(_, line)| line.0.len())
                .collect();
            assert_eq!(lines, [2, 2], "z{z}");
        }
    }

    #[test]
    fn test_clip_trims_start_and_end() {
        // 21 points heading east, 100m apart (in ground meters)
        let lat: f64 = 52.52;
        let meters_per_deg = EARTH_CIRCUMFERENCE / 360.0 * lat.to_radians().cos();
        let track: Vec<_> = (0..=20)
            .map(|i| (13.4 + (i as f64 * 100.0) / meters_per_deg, lat))
            .collect();

        let clip = |trim_dist| {
            let config = db::Config {
                zoom_levels: vec![8],
                trim_dist,
                ..db::Config::default()
            };
            let clipped = test_activity(track.clone()).clip_to_tiles(&config);
            clipped
                .iter()
                .map(|(_, line)| line.0.clone())
                .collect::<Vec<_>>()
        };

        let full = clip(0.0);
        assert_eq!(full.len(), 1);
        assert_eq!(full[0].len(), 21);

        // First/last 5 points (0-400m) fall within the trim distance
        assert_eq!(clip(450.0), [&full[0][5..=15]]);
    }

    fn fixture_line(json: &str) -> Vec<TrackPoint> {
        let coords: Vec<(f64, f64, Option<i64>)> = serde_json::from_str(json).unwrap();
        coords
            .into_iter()
            .map(|(lng, lat, timestamp)| TrackPoint {
                point: Point::new(lng, lat),
                elevation: None,
                timestamp,
            })
            .collect()
    }

    fn remove_gps_jitter_points(mut line: Vec<TrackPoint>) -> Vec<Point> {
        remove_gps_jitter(&mut line);
        line_points(&line)
    }

    fn line_points(line: &[TrackPoint]) -> Vec<Point> {
        line.iter().map(|pt| pt.point).collect()
    }

    #[test]
    fn test_remove_gps_jitter_collapses_cluster() {
        let line = fixture_line(include_str!("../tests/fixtures/stationary_cluster.json"));
        let walk_in = line_points(&line[..=46]);
        assert_eq!(remove_gps_jitter_points(line), walk_in);
    }

    #[test]
    fn test_remove_gps_jitter_keeps_roundabout_laps() {
        let line = fixture_line(include_str!("../tests/fixtures/roundabout_laps.json"));
        let expected = line_points(&line);
        assert_eq!(remove_gps_jitter_points(line), expected);
    }

    #[test]
    fn test_remove_gps_jitter_keeps_pause_and_slow_walk() {
        let line = fixture_line(include_str!("../tests/fixtures/paused_commute.json"));
        let expected = line_points(&line);
        assert_eq!(remove_gps_jitter_points(line), expected);
    }

    #[test]
    fn test_remove_gps_jitter_skips_lines_with_untimed_points() {
        let line = fixture_line(include_str!("../tests/fixtures/untimed_jitter.json"));
        let expected = line_points(&line);
        assert_eq!(remove_gps_jitter_points(line), expected);
    }

    #[test]
    fn test_remove_gps_jitter_keeps_clusters_apart_across_pause() {
        let (a, b) = (Point::new(13.388, 52.492), Point::new(13.46, 52.492));
        let line: Vec<_> = (0..100)
            .map(|t| (a, t))
            .chain((0..10).map(|t| (b, 10_000 + t)))
            .map(|(point, t)| TrackPoint {
                point,
                elevation: None,
                timestamp: Some(t),
            })
            .collect();
        let remaining = remove_gps_jitter_points(line);
        assert!(remaining.iter().all(|&p| p == a || p == b), "{remaining:?}");
        assert_eq!(remaining.iter().filter(|&&p| p == a).count(), 1);
        assert_eq!(remaining.iter().filter(|&&p| p == b).count(), 10);
    }

    #[test]
    fn test_upsert_stores_no_empty_lines() {
        let db = Database::memory().unwrap();
        let mut conn = db.connection().unwrap();
        let track = vec![(13.40, 52.52), (13.41, 52.53), (13.42, 52.54)];
        upsert(
            &mut conn,
            "a.gpx",
            test_activity(track),
            &db::Config::default(),
        )
        .unwrap();

        // length < 8 is based on the encoded coordinate format (2x u16 = 8 bytes)
        let (rows, short): (i64, i64) = conn
            .query_row(
                "SELECT count(*), sum(length(coords) < 8) FROM activity_tiles",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert!(rows > 0);
        assert_eq!(short, 0, "{short} of {rows} rows have < 2 points");
    }

    #[test]
    fn test_reupsert_replaces_tiles_in_place() {
        let db = Database::memory().unwrap();
        let mut conn = db.connection().unwrap();
        let config = db::Config::default();

        let track = vec![(13.40, 52.52), (13.41, 52.53), (13.42, 52.54)];
        let count_tiles = |conn: &rusqlite::Connection| -> i64 {
            conn.query_row("SELECT count(*) FROM activity_tiles", [], |r| r.get(0))
                .unwrap()
        };

        let first = upsert(
            &mut conn,
            "upload:a.gpx",
            test_activity(track.clone()),
            &config,
        )
        .expect("first insert");
        let tiles = count_tiles(&conn);

        let second = upsert(
            &mut conn,
            "upload:a.gpx",
            test_activity(track.clone()),
            &config,
        )
        .expect("second insert");

        assert_eq!(first, second, "re-upsert should reuse the activity id");
        assert_eq!(tiles, count_tiles(&conn), "stale tiles should be replaced");
    }
}
