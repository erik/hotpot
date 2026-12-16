use std::backtrace::BacktraceStatus;
use std::fmt::{Debug, Display};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use clap::{Args, Parser, Subcommand};
use indicatif::{ParallelProgressIterator, ProgressBar, ProgressStyle};
use rayon::iter::{IntoParallelIterator, ParallelIterator};
use time::Date;
use walkdir::WalkDir;

use hotpot_core::activity::{PropertySource, RawActivity, known_files, read_file, upsert};
use hotpot_core::db::{ActivityFilter, Config, Database};
use hotpot_core::filter::PropertyFilter;
use hotpot_core::raster::{LinearGradient, PINKISH};
use hotpot_core::tile::WebMercatorViewport;
use hotpot_core::tile::{LngLat, Tile};
use hotpot_core::{date, db, raster};

use hotpot::external::garmin::{GarminAuth, GarminClient};
use hotpot::external::intervals_icu::{IntervalsIcuAuth, IntervalsIcuClient};
use hotpot::pool::Pool;

pub use hotpot::*;

#[derive(Subcommand)]
enum Commands {
    /// Query information about activities currently stored in the database.
    Activities(ActivitiesCmdArgs),

    /// Import activities from GPX, TCX, and FIT files.
    ///
    /// Imports will be deduplicated (based on file name), so it's safe to run
    /// this twice on the same directory.
    Import(ImportCmdArgs),

    /// Render a single XYZ tile as a PNG.
    Tile(TileCmdArgs),

    /// Render an arbitrary region, defined by a bounding box.
    Render(RenderCmdArgs),

    /// Start an XYZ raster tile server.
    Serve(ServeCmdArgs),

    /// Authenticate with Strava to fetch OAuth tokens for webhook.
    StravaAuth(StravaAuthCmdArgs),

    /// Fetch new activities from an external service into the database.
    Fetch(FetchCmdArgs),

    /// Add or remove areas to hide from rendered heatmaps.
    Mask(MaskCmdArgs),
}

#[derive(Args)]
struct ActivitiesCmdArgs {
    /// Select activities before this date (YYYY-MM-DD).
    #[arg(short, long, value_parser = date::try_parse)]
    before: Option<Date>,

    /// Select activities after this date (YYYY-MM-DD).
    #[arg(short, long, value_parser = date::try_parse)]
    after: Option<Date>,

    /// Filter activities by arbitrary metadata properties
    ///
    /// Examples:
    ///   activity_type in [ride, "gravel ride"]
    ///   elevation_gain > 1000 || total_distance > 200
    ///   moving_time > 14400 && has? heart_rate
    #[arg(short = 'f', long = "filter", verbatim_doc_comment)]
    filter: Option<PropertyFilter>,

    /// Print count of matching activities rather than printing them out
    #[arg(short = 'c', long = "count", default_value = "false")]
    print_count: bool,
}

#[derive(Args)]
struct ImportCmdArgs {
    /// Path to activity data.
    ///
    /// Can also pass a path to a single file.
    path: PathBuf,

    /// Remove all existing activity data before importing.
    #[arg(long, default_value = "false")]
    reset: bool,

    /// Hide points within given distance (meters) of start/end of activity.
    #[arg(short, long, value_parser = clamped(0.0..))]
    trim: Option<f64>,

    /// Path to a CSV with additional activity metadata.
    ///
    /// The `filename` column contains paths (relative to the CSV file)
    /// which will assign properties to each parsed activity.
    #[arg(long)]
    join: Option<PathBuf>,
}

#[derive(Args)]
struct TileCmdArgs {
    /// Tile to render, in "z/x/y" format.
    zxy: Tile,

    /// Select activities before this date (YYYY-MM-DD).
    #[arg(short, long, value_parser = date::try_parse)]
    before: Option<Date>,

    /// Select activities after this date (YYYY-MM-DD).
    #[arg(short, long, value_parser = date::try_parse)]
    after: Option<Date>,

    /// Filter activities by arbitrary metadata properties
    ///
    /// Examples:
    ///   activity_type in [ride, "gravel ride"]
    ///   elevation_gain > 1000 || total_distance > 200
    ///   moving_time > 14400 && has? heart_rate
    #[arg(short, long, verbatim_doc_comment)]
    filter: Option<PropertyFilter>,

    /// Custom color gradient to use for heatmap.
    ///
    /// Represented as a string of threshold values and colors, separated
    /// by `;`. Colors may be written as `RGB`, `RRGGBB`, or `RRGGBBAA`
    ///
    /// For example: `0:001122;25:789;50:334455;75:ffffff33`
    #[arg(short, long)]
    gradient: Option<LinearGradient>,

    /// Width of output image in pixels.
    #[arg(short, long, default_value = "1024", value_parser = clamped(1u32..=(1 << 16)))]
    width: u32,

    /// Path to output image.
    #[arg(short, long, default_value = "tile.png")]
    output: PathBuf,
}

#[derive(Args)]
struct RenderCmdArgs {
    /// Coordinates in order of "west,south,east,north"
    ///
    /// Use a tool like https://boundingbox.klokantech.com/ to generate.
    #[arg(long = "bounds")]
    viewport: WebMercatorViewport,

    /// Width of output image in pixels.
    #[arg(short, long, default_value = "2048", value_parser = clamped(1u32..=(1 << 16)))]
    width: u32,

    /// Height of output image in pixels. If unset, will be derived from aspect
    /// ratio of given bounds.
    #[arg(short = 'H', long, value_parser = clamped(1u32..=(1 << 16)))]
    height: Option<u32>,

    /// Select activities before this date (YYYY-MM-DD).
    #[arg(short, long, value_parser = date::try_parse)]
    before: Option<Date>,

    /// Select activities after this date (YYYY-MM-DD).
    #[arg(short, long, value_parser = date::try_parse)]
    after: Option<Date>,

    /// Filter activities by arbitrary metadata properties
    ///
    /// Examples:
    ///   activity_type in [ride, "gravel ride"]
    ///   elevation_gain > 1000 || total_distance > 200
    ///   moving_time > 14400 && has? heart_rate
    #[arg(short = 'f', long = "filter", verbatim_doc_comment)]
    filter: Option<PropertyFilter>,

    /// Custom color gradient to use for heatmap.
    ///
    /// Represented as a string of threshold values and colors, separated
    /// by `;`. Colors may be written as `RGB`, `RRGGBB`, or `RRGGBBAA`
    ///
    /// For example: `0:001122;25:789;50:334455;75:ffffff33`
    #[arg(short, long)]
    gradient: Option<LinearGradient>,

    /// Path to output image.
    #[arg(short, long, default_value = "tile.png")]
    output: PathBuf,
}

#[derive(Args)]
struct ServeCmdArgs {
    /// Host to listen on.
    #[arg(short = 'H', long, env = "HOTPOT_HOST", default_value = "127.0.0.1")]
    host: String,

    /// Port to listen on.
    #[arg(short, long, env = "HOTPOT_PORT", default_value = "8080")]
    port: u16,

    /// Allow uploading new activities via `/upload` endpoint.
    ///
    /// Remember to set `HOTPOT_UPLOAD_TOKEN` environment variable.
    #[arg(long, default_value = "false")]
    upload: bool,

    /// Allow exporting arbitrary viewports as images via `/render`
    /// endpoint.
    #[arg(long, default_value = "false")]
    render: bool,

    /// Allow looking up activities near a point via `/api/activities/inspect`
    /// endpoint.
    #[arg(long, default_value = "false")]
    inspect: bool,

    /// Enables `/fetch/:source` for pulling new activities from configured
    /// external sources.
    #[arg(long, default_value = "false")]
    fetch: bool,

    /// Enable Strava activity webhook
    ///
    /// Use `strava-auth` subcommand to grab OAuth tokens.
    #[arg(long, default_value = "false")]
    strava_webhook: bool,

    /// Allow cross origin requests (use CORS headers)
    #[arg(long, default_value = "false")]
    cors: bool,
}

#[derive(Args)]
struct StravaAuthCmdArgs {
    /// Host to listen on
    #[arg(short = 'H', long, default_value = "127.0.0.1")]
    host: String,

    /// Port to listen on
    #[arg(short, long, default_value = "8080")]
    port: u16,
}

#[derive(Args)]
struct FetchCmdArgs {
    /// Number of days to look back for new activities.
    #[arg(short, long, default_value = "30",  global = true, value_parser = clamped(1u32..=3650))]
    lookback: u32,

    #[command(subcommand)]
    source: FetchSource,
}

#[derive(Subcommand)]
enum FetchSource {
    /// Fetch new activities from intervals.icu.
    ///
    /// Requires the `INTERVALS_ICU_API_KEY` environment variable.
    IntervalsIcu,

    /// Fetch new activities from the Garmin Connect Personal API.
    ///
    /// Requires the `GARMIN_API_KEY` environment variable.
    Garmin,
}

#[derive(Args)]
struct MaskCmdArgs {
    #[command(subcommand)]
    action: Option<MaskAction>,
}

#[derive(Subcommand)]
enum MaskAction {
    /// Add a hidden (masked) area
    Add {
        /// Name for this area
        name: String,

        /// Center coordinates as "latitude,longitude" in decimal degrees
        #[arg(short, long, value_parser = LngLat::from_latlng_str)]
        latlng: LngLat,

        /// Radius in meters
        #[arg(short, long, default_value = "500", value_parser = clamped(1.0..))]
        radius: f64,
    },

    List,

    /// Remove a mask by name.
    Remove {
        /// Name of the mask to remove
        name: String,
    },
}

#[derive(Args)]
struct GlobalOpts {
    /// Path to database
    #[arg(
        short = 'D',
        long = "db",
        env = "HOTPOT_DB",
        default_value = "./hotpot.sqlite3",
        conflicts_with = "in_memory"
    )]
    db_path: PathBuf,

    /// Create an in-memory database (data won't be persisted)
    #[arg(action, long, conflicts_with = "db_path")]
    in_memory: bool,

    /// Enable verbose logging
    #[arg(short, long)]
    verbose: bool,
}

#[derive(Parser)]
#[command(author, version = env!("VERSION_STRING"), about)]
struct Opts {
    #[clap(flatten)]
    global: GlobalOpts,

    /// Subcommand
    #[command(subcommand)]
    cmd: Commands,
}

impl GlobalOpts {
    fn database_ro(&self) -> anyhow::Result<Pool> {
        if self.in_memory {
            Err(anyhow!(
                "in-memory database is not supported for read-only operations"
            ))
        } else {
            Pool::open(&self.db_path)
        }
    }

    fn database(&self) -> anyhow::Result<Pool> {
        if self.in_memory {
            tracing::warn!("using empty in-memory DB, data will not be persisted");
            Pool::memory()
        } else {
            Pool::new(&self.db_path)
        }
    }
}

fn clamped<T, R>(range: R) -> impl Fn(&str) -> Result<T, String> + Clone + Send + Sync + 'static
where
    T: FromStr<Err: Display> + PartialOrd + Into<f64> + Copy + Send + Sync + 'static,
    R: RangeBounds<T> + Debug + Clone + Send + Sync + 'static,
{
    move |input| {
        let value: T = input.parse().map_err(|err: T::Err| err.to_string())?;
        if !value.into().is_finite() {
            return Err("must be finite".to_string());
        }
        if !range.contains(&value) {
            return Err(format!("must be in range {range:?}"));
        }
        Ok(value)
    }
}

fn main() {
    if let Err(err) = run() {
        eprintln!("[ERROR] {:?}", err);
        let bt = err.backtrace();
        if bt.status() == BacktraceStatus::Captured {
            eprintln!("{}", bt);
        }
        std::process::exit(1);
    }
}

fn run() -> Result<()> {
    let opts = Opts::parse();

    tracing_subscriber::fmt()
        .compact()
        .with_writer(std::io::stderr)
        .with_max_level(if opts.global.verbose {
            tracing::Level::DEBUG
        } else {
            tracing::Level::INFO
        })
        .init();

    match opts.cmd {
        Commands::Activities(args) => command_activity_info(opts.global, args)?,
        Commands::Fetch(args) => command_fetch(opts.global, args)?,
        Commands::Import(args) => command_import_activities(opts.global, args)?,
        Commands::Mask(args) => command_mask(opts.global, args)?,
        Commands::Render(args) => command_render_view(opts.global, args)?,
        Commands::Serve(args) => command_serve(opts.global, args)?,
        Commands::StravaAuth(args) => command_strava_auth(opts.global, args)?,
        Commands::Tile(args) => command_render_tile(opts.global, args)?,
    };

    Ok(())
}

fn command_activity_info(global: GlobalOpts, args: ActivitiesCmdArgs) -> Result<()> {
    let ActivitiesCmdArgs {
        before,
        after,
        filter,
        print_count,
    } = args;
    let db = global.database_ro()?;
    let filter = ActivityFilter::new(before, after, filter);

    if print_count {
        let num_activities = db.activity_count(&filter)?;
        println!("{}", num_activities);
    } else {
        for info in db.activity_info(&filter)? {
            println!(
                "{}",
                serde_json::to_string(&info).expect("ActivityStat should serialize to JSON")
            );
        }
    }
    Ok(())
}

fn command_import_activities(global: GlobalOpts, args: ImportCmdArgs) -> Result<()> {
    let ImportCmdArgs {
        path,
        reset,
        join,
        trim,
    } = args;
    let db = global.database()?;
    let mut config = db.load_config()?;

    if let Some(trim) = trim {
        config.trim_dist = trim;
        db.save_config(&config)?;
    }

    let prop_source = join
        .map(|csv| PropertySource::from_csv(&csv))
        .transpose()?
        .unwrap_or_default();

    if reset {
        db.reset_activities()?;
    }

    // Use absolute path for imports to dedupe more effectively
    let path = path
        .canonicalize()
        .map_err(|err| anyhow!("{:?} {}", path, err))?;

    let bar = if global.verbose {
        ProgressBar::hidden()
    } else {
        ProgressBar::no_length().with_style(ProgressStyle::with_template(
            "{spinner} importing activities [{wide_bar}] {pos}/{len} ({per_sec:0}, ETA: {eta})",
        )?)
    };
    bar.enable_steady_tick(Duration::from_millis(100));

    import_path(&path, &db, &config, &prop_source, &bar)
}

fn import_path(
    path: &Path,
    db: &Pool,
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

fn command_render_tile(global: GlobalOpts, args: TileCmdArgs) -> Result<()> {
    let TileCmdArgs {
        zxy,
        width,
        output,
        filter,
        before,
        after,
        gradient,
    } = args;
    let db = global.database_ro()?;
    let config = db.load_config()?;
    let mut file = BufWriter::new(File::create(output)?);

    let filter = ActivityFilter::new(before, after, filter);
    let gradient = gradient.unwrap_or_else(|| PINKISH.gradient.clone());
    let png = match raster::rasterize_tile(zxy, width, &filter, &db, &config)? {
        Some(raster) => raster.encode_png(&gradient),
        None => raster::encode_empty_png(width, width, &gradient),
    };
    file.write_all(&png)?;

    Ok(())
}

fn command_render_view(global: GlobalOpts, args: RenderCmdArgs) -> Result<()> {
    let RenderCmdArgs {
        viewport,
        width,
        height,
        before,
        after,
        filter,
        gradient,
        output,
    } = args;
    let db = global.database_ro()?;
    let config = db.load_config()?;
    let filter = ActivityFilter::new(before, after, filter);
    let gradient = gradient.unwrap_or_else(|| PINKISH.gradient.clone());
    let mut file = BufWriter::new(File::create(output)?);

    // If height isn't given, maintain the viewport's aspect ratio
    let height = height.unwrap_or_else(|| {
        let aspect_ratio = viewport.height() / viewport.width();
        let scaled_height = aspect_ratio * width as f64;

        // Ensure extreme aspect ratios don't end up with a zero-height image
        scaled_height.max(1.0) as u32
    });

    let png = raster::render_view(viewport, &gradient, width, height, &filter, &db, &config)?;
    file.write_all(&png)?;
    Ok(())
}

fn command_serve(global: GlobalOpts, args: ServeCmdArgs) -> Result<()> {
    let ServeCmdArgs {
        host,
        port,
        upload,
        render,
        inspect,
        fetch,
        strava_webhook,
        cors,
    } = args;
    let db = global.database()?;

    let addr = format!("{}:{}", host, port).parse()?;
    let routes = web::RouteConfig {
        strava_webhook,
        upload,
        render,
        inspect,
        fetch,
        tiles: true,
        strava_auth: false,
    };

    let config = web::Config {
        cors,
        routes,
        upload_token: std::env::var("HOTPOT_UPLOAD_TOKEN").ok(),
    };

    web::run_blocking(addr, db, config)
}

fn command_strava_auth(global: GlobalOpts, args: StravaAuthCmdArgs) -> Result<()> {
    let StravaAuthCmdArgs { host, port } = args;
    let db = global.database()?;
    let addr = format!("{}:{}", host, port).parse()?;
    let routes = web::RouteConfig {
        strava_auth: true,
        tiles: false,
        strava_webhook: false,
        upload: false,
        render: false,
        fetch: false,
        inspect: false,
    };

    let config = web::Config {
        routes,
        cors: false,
        upload_token: None,
    };

    println!(
        "==============================\
        \nOpen http://{}/strava/auth in your browser.\
        \n==============================",
        addr
    );
    web::run_blocking(addr, db, config)
}

fn command_fetch(global: GlobalOpts, args: FetchCmdArgs) -> Result<()> {
    let db = global.database()?;
    let db_config = db.load_config()?;
    let rt = tokio::runtime::Runtime::new()?;

    let lookback = args.lookback;
    let (added, source) = match args.source {
        FetchSource::IntervalsIcu => {
            let auth = IntervalsIcuAuth::from_env()
                .ok_or_else(|| anyhow!("INTERVALS_ICU_API_KEY environment variable is not set"))?;
            let client = IntervalsIcuClient::new(&auth);
            let added = rt.block_on(client.fetch(&db, &db_config, lookback))?;
            (added, "intervals.icu")
        }
        FetchSource::Garmin => {
            let auth = GarminAuth::from_env()
                .ok_or_else(|| anyhow!("GARMIN_API_KEY environment variable is not set"))?;
            let added = rt.block_on(GarminClient::fetch_with(&auth, &db, &db_config, lookback))?;
            (added, "Garmin")
        }
    };

    println!("Fetched {added} new activities from {source}");
    Ok(())
}

fn command_mask(global: GlobalOpts, args: MaskCmdArgs) -> Result<()> {
    match args.action.unwrap_or(MaskAction::List) {
        MaskAction::Add {
            name,
            latlng,
            radius,
        } => {
            let db = global.database()?;
            let mut config = db.load_config()?;

            let mask = db::ActivityMask {
                name: name.clone(),
                lat: latlng.0.y(),
                lng: latlng.0.x(),
                radius,
            };

            // Overwrite existing mask with same name if one exists
            if let Some(existing) = config.activity_mask.iter_mut().find(|m| m.name == name) {
                println!("Replaced existing mask: {}", existing);
                *existing = mask.clone();
            } else {
                config.activity_mask.push(mask.clone());
            }

            db.save_config(&config)?;
            println!("Created masked area: {}", mask);
        }

        MaskAction::Remove { name } => {
            let db = global.database()?;
            let mut config = db.load_config()?;
            let index = config
                .activity_mask
                .iter()
                .position(|m| m.name == name)
                .ok_or_else(|| anyhow::anyhow!("no such activity mask '{}'", name))?;
            config.activity_mask.remove(index);
            db.save_config(&config)?;
            println!("Removed masked area '{}'", name);
        }

        MaskAction::List => {
            let db = global.database_ro()?;
            let config = db.load_config()?;

            if config.activity_mask.is_empty() {
                println!("No masked areas added yet");
            }

            for m in config.activity_mask.iter() {
                println!("  {}", m);
            }
        }
    }

    Ok(())
}
