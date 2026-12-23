use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::mpsc;

use anyhow::{Context, Result, anyhow};
use csv::StringRecord;
use indicatif::{ParallelProgressIterator, ProgressBar};
use rayon::iter::{IntoParallelIterator, ParallelIterator};
use walkdir::WalkDir;

use crate::activity::{RawActivity, known_files, read_file, upsert};
use crate::db::{Config, Database};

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

pub fn import_path(
    path: &Path,
    db: &Database,
    config: &Config,
    prop_source: &PropertySource,
    bar: &ProgressBar,
) -> Result<()> {
    let mut conn = db.connection()?;

    // Skip any files that are already in the database.
    let known_files = known_files(&conn)?;

    let imported = AtomicU32::new(0);
    let skipped = AtomicU32::new(0);
    let failed = AtomicU32::new(0);

    let files: Vec<_> = WalkDir::new(path)
        .into_iter()
        .filter_map(|entry| {
            let entry = entry.ok().take_if(|e| e.file_type().is_file())?;
            let path = entry.into_path();
            let file_key = prop_source.file_key(&path)?;
            if known_files.contains(&file_key) {
                tracing::debug!(?path, "skipping, already imported");
                skipped.fetch_add(1, Ordering::Relaxed);
                return None;
            }
            Some((path, file_key))
        })
        .collect();
    bar.set_length(files.len() as u64);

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

        let read_result = files
            .into_par_iter()
            .progress_with(bar.clone())
            .filter_map(|(path, file_key)| {
                let activity = read_file(&path)
                    .inspect_err(|err| {
                        bar.suspend(|| tracing::error!(?path, ?err, "failed to read activity"));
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

    bar.finish_and_clear();
    tracing::info!(
        ?imported,
        ?skipped,
        ?failed,
        ?path,
        elapsed = ?bar.elapsed(),
        "finished"
    );

    Ok(())
}
