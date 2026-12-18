//! CLF3 - Wabbajack Modlist Installer
//!
//! Named after Chlorine Trifluoride - burns through modlists
//! like CLF3 burns through concrete.

// Use mimalloc — returns freed pages to OS aggressively, preventing RSS bloat
// during extraction where hundreds of large buffers are allocated and freed.
// glibc malloc holds onto freed arena pages; mimalloc uses OS-native page return.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

mod archive;
mod browser_gui;
mod bsa;
mod collections_gui;
mod downloaders;
mod fluorine;
mod game_finder;
mod game_index;
mod hash;
mod installer;
mod modlist;
mod momw_gui;
mod octodiff;
mod paths;
mod secrets;
mod settings;
mod steam;
mod textures;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand, ValueEnum};
use installer::{
    CliReporter, ExtractStrategy, InstallConfig, Installer, JsonEventWriter, JsonReporter,
    ProgressCallback, ProgressMode, ProgressReporter, StdioHost,
};

/// CLI-facing enum for the `--extract` flag. Maps to the internal
/// `installer::ExtractStrategy` used by the install pipeline.
#[derive(Copy, Clone, Debug, ValueEnum)]
enum ExtractStrategyArg {
    /// Extract archives as they finish downloading. Network + CPU overlap.
    Streaming,
    /// Download everything first, then run 4 sequential extract phases.
    Phased,
}

impl From<ExtractStrategyArg> for ExtractStrategy {
    fn from(arg: ExtractStrategyArg) -> Self {
        match arg {
            ExtractStrategyArg::Streaming => ExtractStrategy::Streaming,
            ExtractStrategyArg::Phased => ExtractStrategy::Phased,
        }
    }
}

/// CLI-facing progress rendering mode.
#[derive(Copy, Clone, Debug, ValueEnum)]
enum ProgressModeArg {
    /// Use full progress on terminals and plain lines otherwise.
    Auto,
    /// Interactive progress with system status and active worker slots.
    Full,
    /// Line-oriented human-readable progress.
    Plain,
}

impl From<ProgressModeArg> for ProgressMode {
    fn from(arg: ProgressModeArg) -> Self {
        match arg {
            ProgressModeArg::Auto => ProgressMode::Auto,
            ProgressModeArg::Full => ProgressMode::Full,
            ProgressModeArg::Plain => ProgressMode::Plain,
        }
    }
}
use std::io::IsTerminal;
use std::path::PathBuf;
use std::sync::Arc;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter, Layer};

#[derive(Parser)]
#[command(name = "clf3")]
#[command(author = "CLF3 Team")]
#[command(version)]
#[command(
    about = "Wabbajack modlist installer - burns through modlists like CLF3 burns through concrete"
)]
struct Cli {
    /// When omitted (e.g. double-click from a file manager), the browser
    /// GUI opens. Pass `clf3 help` to see all subcommands.
    #[command(subcommand)]
    command: Option<Commands>,

    /// Enable verbose logging (use RUST_LOG=debug for more detail)
    #[arg(short, long, global = true)]
    verbose: bool,
}

#[derive(Subcommand)]
#[allow(clippy::large_enum_variant)]
enum Commands {
    /// Inspect and plan Nexus Collections without loading account credentials.
    Collection(clf3::collection::cli::CollectionArgs),
    /// Plan Modding-OpenMW (OpenMW) mod lists from modding-openmw.com.
    Momw(clf3::momw::cli::MomwArgs),
    /// Grow and query the index of known game-file hashes and versions.
    GameIndex(clf3::game_index::cli::GameIndexArgs),
    /// Log in to Steam and keep the login saved between runs.
    Steam(clf3::steam::cli::SteamArgs),
    /// Browse available Wabbajack modlists
    Browser,

    /// Emit the Wabbajack gallery as JSON for graphical hosts.
    Gallery {
        /// Ignore the on-disk cache and refresh repository metadata.
        #[arg(long)]
        refresh: bool,

        /// Include host-facing metadata such as locally detected game types.
        #[arg(long)]
        host_metadata: bool,
    },

    /// Install a Wabbajack modlist
    Install {
        /// Path or URL to the .wabbajack file
        wabbajack_file: String,

        /// Directory for downloaded archives
        downloads: PathBuf,

        /// Installation target directory (where mods will be installed)
        output: PathBuf,

        /// Game installation directory (overrides auto-detection)
        #[arg(short, long)]
        game: Option<PathBuf>,

        /// Nexus Mods API key (overrides saved setting)
        #[arg(long, env = "NEXUS_API_KEY")]
        nexus_key: Option<String>,

        /// Nexus Mods OAuth bearer token (takes precedence over API key)
        #[arg(long, env = "NEXUS_OAUTH_TOKEN")]
        nexus_oauth_token: Option<String>,

        /// Maximum concurrent downloads (defaults to CPU thread count)
        #[arg(short, long)]
        concurrent: Option<usize>,

        /// Maximum parallel workers for extraction/install phase
        #[arg(long)]
        install_workers: Option<usize>,

        /// Maximum number of BSA/BA2 archives processed concurrently (default: 1)
        #[arg(long)]
        bsa_workers: Option<usize>,

        /// Maximum number of 7z archives processed concurrently (defaults to CPU thread count)
        #[arg(long)]
        sevenzip_workers: Option<usize>,

        /// LoversLab email (overrides saved setting)
        #[arg(long, env = "LOVERSLAB_EMAIL")]
        ll_email: Option<String>,

        /// LoversLab password (overrides saved setting)
        #[arg(long, env = "LOVERSLAB_PASSWORD")]
        ll_password: Option<String>,

        /// Extraction strategy.
        ///
        /// - `streaming` (default): extract archives incrementally as they
        ///   finish downloading — best for large (>50 GB) modlists where the
        ///   download dominates wall-clock time. CPU and network run fully in
        ///   parallel.
        /// - `phased`: wait for all downloads to finish, then run 4 sequential
        ///   phases at full CPU. Better for small modlists where download is
        ///   short and CPU-heavy work (DDS, BSA) dominates.
        #[arg(long, value_enum, default_value_t = ExtractStrategyArg::Streaming)]
        extract: ExtractStrategyArg,

        /// Progress output mode.
        #[arg(long, value_enum, default_value_t = ProgressModeArg::Auto)]
        progress: ProgressModeArg,

        /// Override the modlist gallery `machine_name` recorded with this
        /// install. Defaults to a lookup against
        /// `Settings::browser_list_paths` keyed by the output directory.
        #[arg(long)]
        machine_name: Option<String>,

        /// Write the final InstallStats (downloads, directives, failures,
        /// manual-download list) as JSON to this path. Useful for external
        /// tooling driving CLF3.
        #[arg(long)]
        report_json: Option<PathBuf>,

        /// Emit newline-delimited JSON progress events to stdout.
        ///
        /// Human-readable detail output is written to stderr in this mode.
        #[arg(long)]
        jackify: bool,

        /// Resolve protected and manual downloads through a versioned stdio
        /// host protocol. Requires --jackify.
        #[arg(long)]
        hosted: bool,
    },

    /// Download a .wabbajack file from the Wabbajack CDN
    Fetch {
        /// CDN URL of the .wabbajack file
        url: String,

        /// Output path for the downloaded file
        #[arg(short, long)]
        output: PathBuf,
    },

    /// Modlist update management (check for / apply gallery updates).
    Modlist {
        #[command(subcommand)]
        action: ModlistAction,
    },

    /// Set and verify your Nexus Mods API key
    SetApiKey {
        /// Your Nexus Mods API key
        key: String,
    },

    /// Set and verify your LoversLab login credentials
    SetLlLogin {
        /// LoversLab email or username
        email: String,
        /// LoversLab password
        password: String,
    },

    /// List available GPUs for texture encoding
    ListGpu {
        /// Emit the GPU list as JSON instead of the human-readable table.
        #[arg(long)]
        json: bool,
    },

    /// Select a GPU for texture encoding (use list-gpu to see indices)
    SelectGpu {
        /// GPU index from list-gpu (or "auto" for automatic selection)
        index: String,
    },

    /// Show current saved settings
    Config,

    /// Show information about a Wabbajack modlist
    Info {
        /// Path to the .wabbajack file
        wabbajack_file: PathBuf,
    },

    /// Explicit Fluorine Manager utilities (never run automatically).
    Fluorine {
        #[command(subcommand)]
        action: FluorineAction,
    },
}

#[derive(Subcommand)]
enum FluorineAction {
    /// Show whether Fluorine is detected and where.
    Status,

    /// Download the latest Fluorine release and extract it to
    /// ~/.local/share/fluorine-manager (or `--dest` if given).
    Install {
        /// Override the install destination directory.
        #[arg(long)]
        dest: Option<PathBuf>,
    },

    /// Register an existing install directory as a Fluorine portable instance.
    Register {
        /// Path to the modlist install directory (must contain ModOrganizer.ini).
        install_dir: PathBuf,

        /// Also set this as the current instance Fluorine opens by default.
        #[arg(long)]
        make_current: bool,
    },

    /// Make sure Fluorine is available on disk (downloading the latest
    /// release if not), and print where it lives. No registration step is
    /// performed — useful as a "primer" for launcher tooling.
    Ensure {
        /// Emit `{"binary": "...", "source": "..."}` as JSON instead of the
        /// human-readable line.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand)]
enum ModlistAction {
    /// Check installed modlists against the gallery for newer versions.
    ///
    /// With no name, scans every install CLF3 knows about. With `--name`,
    /// reports only that modlist. The name accepts gallery `machine_name`
    /// values or partial-name queries (resolved like the GUI search bar).
    Check {
        /// Only check this modlist. Accepts a full or partial name.
        #[arg(long)]
        name: Option<String>,

        /// Emit the report as JSON instead of a human-readable table.
        #[arg(long)]
        json: bool,
    },

    /// Re-install a modlist against the latest gallery version. Reuses the
    /// install + downloads directories recorded in `.clf3-install.json`.
    Update {
        /// Full or partial modlist name. Partial names use the same
        /// matching rules as the gallery search bar.
        name: String,

        /// Skip the version-diff confirmation prompt.
        #[arg(long)]
        yes: bool,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    // Collection inspection is read-only and credential-free. Do not initialize
    // settings, a browser, NXM registration, or persistent log files for it.
    if let Some(Commands::Collection(args)) = &cli.command {
        return clf3::collection::cli::run(args).await;
    }
    // MOMW list planning only reads public site data; same credential-free path.
    if let Some(Commands::Momw(args)) = &cli.command {
        return clf3::momw::cli::run(args).await;
    }
    // The game index is local data only; no credentials or settings needed.
    if let Some(Commands::GameIndex(args)) = &cli.command {
        return clf3::game_index::cli::run(args).await;
    }
    // Steam login manages only its own saved-login file.
    if let Some(Commands::Steam(args)) = &cli.command {
        return clf3::steam::cli::run(args).await;
    }

    // Set up file logging (always enabled) next to the executable
    let log_dir = std::env::current_exe()
        .ok()
        .and_then(|p| p.parent().map(|p| p.to_path_buf()))
        .unwrap_or_else(|| PathBuf::from("."));

    // Create timestamped log filename
    let timestamp = chrono::Local::now().format("%Y-%m-%d_%H-%M-%S");
    let log_filename = format!("clf3-{}.log", timestamp);

    // Set up file appender
    let file_appender = tracing_appender::rolling::never(&log_dir, &log_filename);
    let (non_blocking, _guard) = tracing_appender::non_blocking(file_appender);

    // Create filter - file gets info level, console follows user preference
    let file_filter = EnvFilter::new("clf3=info,warn");
    let console_filter = EnvFilter::from_default_env().add_directive(if cli.verbose {
        "clf3=debug".parse()?
    } else {
        "clf3=warn".parse()?
    });

    // File layer (always enabled)
    let file_layer = tracing_subscriber::fmt::layer()
        .with_writer(non_blocking)
        .with_ansi(false)
        .with_filter(file_filter);

    // Default to opening the browser when invoked with no subcommand — makes
    // double-click from a desktop / file manager Just Work.
    let command = cli.command.unwrap_or(Commands::Browser);
    let json_progress = matches!(&command, Commands::Install { jackify: true, .. });

    let requested_progress_mode = if json_progress {
        ProgressMode::Plain
    } else {
        match &command {
            Commands::Install { progress, .. } => (*progress).into(),
            // `modlist update` runs a full install through this reporter.
            Commands::Modlist {
                action: ModlistAction::Update { .. },
            } => ProgressMode::Auto,
            // Other commands (Browser, SetApiKey, ListGpu, Config, Info, Fluorine…)
            // never spawn the worker pool — keep the CLI reporter silent so the
            // "System: starting…" / "Workers" UI doesn't render on top of them.
            _ => ProgressMode::Plain,
        }
    };
    // Create CLI reporter for progress bars — must exist before tracing init
    // so its writer factory can route tracing output through the live display.
    // `Auto` resolves to Full on a terminal and Plain otherwise.
    let cli_reporter = CliReporter::new(16, requested_progress_mode);

    // Console layer — routes through CliReporter's MultiProgress unless stdout
    // is reserved for newline-delimited JSON.
    let console_layer = if json_progress {
        tracing_subscriber::fmt::layer()
            .with_writer(std::io::stderr)
            .with_ansi(std::io::stderr().is_terminal())
            .with_filter(console_filter)
            .boxed()
    } else {
        // Compact console lines ("WARN message"); the log file keeps
        // timestamps and module targets.
        tracing_subscriber::fmt::layer()
            .with_writer(cli_reporter.make_writer_factory())
            .with_ansi(std::io::stderr().is_terminal())
            .without_time()
            .with_target(cli.verbose)
            .with_filter(console_filter)
            .boxed()
    };

    tracing_subscriber::registry()
        .with(file_layer)
        .with(console_layer)
        .init();

    let log_path = log_dir.join(&log_filename);
    tracing::info!("CLF3 started, logging to {}", log_path.display());

    // Panic hook: log panics from ANY thread to the log file before aborting.
    let panic_log = log_path.clone();
    std::panic::set_hook(Box::new(move |info| {
        let thread = std::thread::current();
        let thread_name = thread.name().unwrap_or("<unnamed>");
        let location = info
            .location()
            .map(|l| format!("{}:{}:{}", l.file(), l.line(), l.column()))
            .unwrap_or_else(|| "unknown".into());
        let payload = if let Some(s) = info.payload().downcast_ref::<&str>() {
            s.to_string()
        } else if let Some(s) = info.payload().downcast_ref::<String>() {
            s.clone()
        } else {
            "Box<dyn Any>".into()
        };
        let msg = format!(
            "PANIC on thread '{}' at {}:\n  {}\n  backtrace: {:?}",
            thread_name,
            location,
            payload,
            std::backtrace::Backtrace::force_capture()
        );
        tracing::error!("{}", msg);
        if let Ok(mut f) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&panic_log)
        {
            use std::io::Write;
            let _ = writeln!(f, "\n[PANIC] {}", msg);
        }
        eprintln!("PANIC: {}", msg);
    }));

    // Signal handler: log SIGTERM/SIGHUP so we know what killed the process.
    {
        let signal_log = log_path.clone();
        std::thread::spawn(move || {
            use std::sync::atomic::{AtomicBool, Ordering};
            static TERM: AtomicBool = AtomicBool::new(false);
            static HUP: AtomicBool = AtomicBool::new(false);

            unsafe {
                libc::signal(
                    libc::SIGTERM,
                    sigterm_handler as *const () as libc::sighandler_t,
                );
                libc::signal(
                    libc::SIGHUP,
                    sighup_handler as *const () as libc::sighandler_t,
                );
            }

            extern "C" fn sigterm_handler(_: libc::c_int) {
                TERM.store(true, Ordering::SeqCst);
            }
            extern "C" fn sighup_handler(_: libc::c_int) {
                HUP.store(true, Ordering::SeqCst);
            }

            loop {
                std::thread::sleep(std::time::Duration::from_millis(100));
                if TERM.load(Ordering::SeqCst) {
                    let rss = installer::current_rss_kb().unwrap_or(0);
                    let msg = format!(
                        "Received SIGTERM — process being killed externally. RSS: {}MB",
                        rss / 1024
                    );
                    tracing::error!("{}", msg);
                    if let Ok(mut f) = std::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(&signal_log)
                    {
                        use std::io::Write;
                        let _ = writeln!(f, "\n[SIGNAL] {}", msg);
                    }
                    eprintln!("{}", msg);
                    std::process::exit(143);
                }
                if HUP.load(Ordering::SeqCst) {
                    let msg = "Received SIGHUP — terminal closed or session ended";
                    tracing::error!("{}", msg);
                    if let Ok(mut f) = std::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(&signal_log)
                    {
                        use std::io::Write;
                        let _ = writeln!(f, "\n[SIGNAL] {}", msg);
                    }
                    eprintln!("{}", msg);
                    std::process::exit(129);
                }
            }
        });
    }

    match command {
        Commands::Collection(_) => unreachable!("collection commands return before initialization"),
        Commands::Momw(_) => unreachable!("momw commands return before initialization"),
        Commands::GameIndex(_) => unreachable!("game-index commands return before initialization"),
        Commands::Steam(_) => unreachable!("steam commands return before initialization"),
        Commands::Browser => {
            if let Err(e) = browser_gui::launch_browser() {
                eprintln!("Browser GUI error: {}", e);
                std::process::exit(1);
            }
        }

        Commands::Gallery {
            refresh,
            host_metadata,
        } => {
            let mut browser = modlist::ModlistBrowser::new()?;
            if !refresh && modlist::ModlistBrowser::has_recent_cache() {
                let _ = browser.load_cache();
            }
            if refresh || browser.modlists().is_empty() {
                browser.fetch_modlists().await?;
                let _ = browser.save_cache();
            }
            if host_metadata {
                use game_finder::{detect_all_games, find_by_gog_id, find_by_steam_id, Launcher};
                use std::collections::BTreeSet;

                let search_index =
                    if !refresh && modlist::ModlistBrowser::has_recent_search_index_cache() {
                        modlist::ModlistBrowser::load_search_index_cache().ok()
                    } else {
                        match browser.fetch_search_index().await {
                            Ok(index) => {
                                let _ = modlist::ModlistBrowser::save_search_index_cache(&index);
                                Some(index)
                            }
                            Err(error) => {
                                eprintln!("[gallery] Mod filters unavailable: {error}");
                                None
                            }
                        }
                    };

                let mut installed_games = BTreeSet::new();
                for game in detect_all_games().games {
                    let known = match game.launcher {
                        Launcher::Steam { .. } => find_by_steam_id(&game.app_id),
                        Launcher::Heroic { .. } => find_by_gog_id(&game.app_id),
                    };
                    if let Some(game_type) = known.and_then(|game| game.wabbajack_type) {
                        installed_games.insert(game_type.to_ascii_lowercase());
                    }
                }
                println!(
                    "{}",
                    serde_json::to_string(&serde_json::json!({
                        "modlists": browser.modlists(),
                        "installed_games": installed_games,
                        "search_index": search_index,
                    }))?
                );
            } else {
                println!("{}", serde_json::to_string(browser.modlists())?);
            }
        }

        Commands::SetApiKey { key } => {
            println!("Verifying Nexus API key...");
            let nexus = downloaders::NexusDownloader::new(&key)?;
            match nexus.validate().await {
                Ok(user_info) => {
                    let mut settings = settings::Settings::load();
                    settings.nexus_api_key = key;
                    settings.save()?;
                    println!(
                        "API key verified! Logged in as: {} (Premium: {})",
                        user_info.name,
                        if user_info.is_premium { "Yes" } else { "No" }
                    );
                }
                Err(e) => {
                    eprintln!("API key verification failed: {}", e);
                    std::process::exit(1);
                }
            }
        }

        Commands::SetLlLogin { email, password } => {
            println!("Verifying LoversLab login...");
            match downloaders::LoversLabDownloader::login(&email, &password).await {
                Ok(_) => {
                    let mut settings = settings::Settings::load();
                    settings.loverslab_email = email;
                    settings.loverslab_password = password;
                    settings.save()?;
                    println!("LoversLab login verified and saved!");
                }
                Err(e) => {
                    eprintln!("LoversLab login failed: {}", e);
                    std::process::exit(1);
                }
            }
        }

        Commands::ListGpu { json } => {
            let gpus = textures::list_gpus();
            if json {
                println!("{}", serde_json::to_string_pretty(&gpus)?);
            } else if gpus.is_empty() {
                println!("No GPUs detected.");
            } else {
                println!("Available GPUs:");
                for gpu in &gpus {
                    println!(
                        "  [{}] {} ({}, {})",
                        gpu.adapter_index, gpu.name, gpu.backend, gpu.device_type
                    );
                }
                let settings = settings::Settings::load();
                match settings.gpu_index {
                    Some(idx) => println!("\nCurrently selected: [{}] {}", idx, settings.gpu_name),
                    None => println!("\nCurrently selected: auto"),
                }
            }
        }

        Commands::SelectGpu { index } => {
            if index == "auto" {
                let mut settings = settings::Settings::load();
                settings.gpu_index = None;
                settings.gpu_name = String::new();
                settings.save()?;
                println!("GPU selection set to: auto (recommended)");
            } else {
                let idx: usize = index.parse().map_err(|_| {
                    anyhow::anyhow!(
                        "Invalid GPU index '{}'. Use a number from list-gpu or 'auto'.",
                        index
                    )
                })?;
                let gpus = textures::list_gpus();
                let gpu = gpus
                    .iter()
                    .find(|g| g.adapter_index == idx)
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "GPU index {} not found. Run 'clf3 list-gpu' to see available GPUs.",
                            idx
                        )
                    })?;
                let mut settings = settings::Settings::load();
                settings.gpu_index = Some(idx);
                settings.gpu_name = gpu.name.clone();
                settings.save()?;
                println!(
                    "GPU selected: [{}] {} ({}, {})",
                    idx, gpu.name, gpu.backend, gpu.device_type
                );
            }
        }

        Commands::Config => {
            let settings = settings::Settings::load();
            let path = settings::Settings::settings_path()
                .map(|p| p.display().to_string())
                .unwrap_or_else(|_| "unknown".into());
            println!("Settings file: {}", path);
            println!();
            println!(
                "Nexus API key:    {}",
                if settings.nexus_api_key.is_empty() {
                    "(not set)"
                } else {
                    "(set)"
                }
            );
            println!(
                "LoversLab login:  {}",
                if settings.loverslab_email.is_empty() {
                    "(not set)"
                } else {
                    settings.loverslab_email.as_str()
                }
            );
            println!(
                "GPU:              {}",
                match settings.gpu_index {
                    Some(idx) => format!("[{}] {}", idx, settings.gpu_name),
                    None => "auto".into(),
                }
            );
            if !settings.patch_cache_dir.is_empty() {
                println!("Patch cache:      {}", settings.patch_cache_dir);
            }
        }

        Commands::Install {
            wabbajack_file,
            downloads,
            output,
            game,
            nexus_key,
            nexus_oauth_token,
            concurrent,
            install_workers,
            bsa_workers,
            sevenzip_workers,
            ll_email,
            ll_password,
            extract,
            progress: _,
            machine_name,
            report_json,
            jackify,
            hosted,
        } => {
            if hosted && !jackify {
                anyhow::bail!("--hosted requires --jackify so stdout remains strict NDJSON");
            }

            let hosted_writer = hosted.then(JsonEventWriter::stdout);
            let hosted_bridge = if let Some(writer) = hosted_writer.clone() {
                let bridge = StdioHost::start(writer);
                bridge.wait_until_ready().await?;
                Some(bridge)
            } else {
                None
            };
            // Remember the original CLI argument as a URL if it was one — it
            // ends up recorded in `.clf3-install.json` so `modlist update`
            // can fall back to it later.
            let original_wabbajack_url = if wabbajack_file.starts_with("http://")
                || wabbajack_file.starts_with("https://")
            {
                Some(wabbajack_file.clone())
            } else {
                None
            };

            // If wabbajack_file is a URL, download it first.
            let wabbajack_file = if original_wabbajack_url.is_some() {
                fetch_wabbajack_from_url(&wabbajack_file, jackify).await?
            } else {
                PathBuf::from(&wabbajack_file)
            };

            if let Some(writer) = &hosted_writer {
                let plan = modlist::parse_wabbajack_file(&wabbajack_file)?;
                let download_size: u64 = plan.archives.iter().map(|archive| archive.size).sum();
                let artifacts: Vec<_> = plan
                    .archives
                    .iter()
                    .filter_map(|archive| match &archive.state {
                        modlist::DownloadState::Nexus(nexus) => {
                            let subtitle = [nexus.author.as_deref(), nexus.version.as_deref()]
                                .into_iter()
                                .flatten()
                                .filter(|value| !value.is_empty())
                                .collect::<Vec<_>>()
                                .join(" · ");
                            Some(serde_json::json!({
                                "name": archive.name,
                                "display_name": nexus.name.as_deref().unwrap_or(&archive.name),
                                "subtitle": subtitle,
                                "image_url": nexus.image_url,
                            }))
                        }
                        _ => None,
                    })
                    .collect();
                writer.emit_value(&serde_json::json!({
                    "type": "plan_ready",
                    "name": plan.name,
                    "author": plan.author,
                    "version": plan.version,
                    "game": plan.game_type,
                    "archive_count": plan.archives.len(),
                    "download_size": download_size,
                    "directive_count": plan.directives.len(),
                    "artifacts": artifacts,
                }));
            }

            let settings = settings::Settings::load();

            let nexus_oauth_token = if hosted {
                None
            } else {
                nexus_oauth_token.filter(|token| !token.trim().is_empty())
            };

            // Resolve Nexus credentials: CLI/env OAuth token > CLI/env API key > saved API key.
            let nexus_key = if hosted {
                String::new()
            } else {
                nexus_key
                    .or_else(|| {
                        if settings.nexus_api_key.is_empty() {
                            None
                        } else {
                            Some(settings.nexus_api_key.clone())
                        }
                    })
                    .or_else(|| nexus_oauth_token.is_some().then(String::new))
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "Nexus API key or OAuth token required. Set an API key with `clf3 set-api-key YOUR_KEY` or pass --nexus-oauth-token"
                        )
                    })?
            };

            // Resolve LL credentials: CLI arg > env var > saved settings
            let ll_email = ll_email.unwrap_or_else(|| settings.loverslab_email.clone());
            let ll_password = ll_password.unwrap_or_else(|| settings.loverslab_password.clone());

            // Game dir: CLI arg > auto-detect from modlist
            let mut game_note = String::new();
            let game_dir = match game {
                Some(g) => g,
                None => {
                    // Try to auto-detect game path from the modlist's game type,
                    // preferring installs whose game files actually match the
                    // modlist's expected hashes (Steam first, then Heroic/GOG).
                    match auto_detect_game_dir(&wabbajack_file) {
                        Some((p, store)) => {
                            game_note = format!("{}, auto-detected", store);
                            p
                        }
                        None => {
                            anyhow::bail!(
                                "Could not auto-detect a game directory with matching files. \
                                 Specify one with --game PATH"
                            );
                        }
                    }
                }
            };
            let resolved_game_dir = game_dir.clone();

            // Default to CPU thread count
            let thread_count = std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(4);
            let concurrent = concurrent.unwrap_or(thread_count).max(1);
            let install_workers = install_workers.unwrap_or(thread_count).max(1);
            let bsa_workers = bsa_workers.unwrap_or(1).max(1);
            let sevenzip_workers = sevenzip_workers.unwrap_or(thread_count).max(1);

            let workers_line = format!(
                "{} downloads · {} install · {} 7z · {} BSA",
                concurrent, install_workers, sevenzip_workers, bsa_workers
            );

            let patch_cache_dir = if settings.patch_cache_dir.is_empty() {
                None
            } else {
                Some(PathBuf::from(&settings.patch_cache_dir))
            };

            // Best-effort machine_name resolution. Explicit `--machine-name`
            // wins. Otherwise fall back to a unique entry in
            // `Settings::browser_list_paths` whose install_dir matches
            // `output` — the GUI populates this when the user picks paths
            // from the gallery, so most "from gallery" installs land here.
            let resolved_machine_name = machine_name
                .clone()
                .filter(|s| !s.is_empty())
                .or_else(|| derive_machine_name_from_settings(&settings, &output));

            let (progress_callback, active_reporter): (
                Option<ProgressCallback>,
                Arc<dyn ProgressReporter>,
            ) = if jackify {
                let writer = hosted_writer.unwrap_or_else(JsonEventWriter::stdout);
                let callback = JsonReporter::download_skipped_callback(writer.clone());
                (
                    Some(callback),
                    JsonReporter::new(writer) as Arc<dyn ProgressReporter>,
                )
            } else {
                (None, cli_reporter.clone() as Arc<dyn ProgressReporter>)
            };

            let summary_output = output.clone();
            let summary_downloads = downloads.clone();
            let header_game = if game_note.is_empty() {
                game_dir.display().to_string()
            } else {
                format!("{}  ({})", game_dir.display(), game_note)
            };

            let config = InstallConfig {
                wabbajack_path: wabbajack_file,
                output_dir: output,
                downloads_dir: downloads,
                game_dir,
                nexus_api_key: nexus_key,
                nexus_oauth_token,
                max_concurrent_downloads: concurrent,
                max_install_workers: install_workers,
                max_parallel_bsa_archives: bsa_workers,
                max_parallel_7z_archives: sevenzip_workers,
                patch_cache_dir,
                progress_callback,
                reporter: active_reporter.clone(),
                loverslab_email: ll_email,
                loverslab_password: ll_password,
                extract_strategy: extract.into(),
                machine_name: resolved_machine_name,
                wabbajack_url: original_wabbajack_url,
                hosted_download_provider: hosted_bridge
                    .clone()
                    .map(|host| host as Arc<dyn installer::HostedDownloadProvider>),
                cancellation_token: hosted_bridge
                    .as_ref()
                    .map(|host| {
                        installer::HostedDownloadProvider::cancellation_token(host.as_ref())
                    })
                    .unwrap_or_default(),
            };

            active_reporter.status("Loading modlist...");
            let install_started = std::time::Instant::now();
            let mut installer = Installer::new(config)?;

            let reporter = active_reporter.as_ref();
            let heading = |text: &str| {
                console::style(text.to_string())
                    .bold()
                    .for_stderr()
                    .to_string()
            };
            reporter.log(&heading(&format!("CLF3 {}", env!("CARGO_PKG_VERSION"))));
            let rows = [
                ("Modlist", installer.modlist_summary().unwrap_or_default()),
                ("Game", header_game),
                ("Install", summary_output.display().to_string()),
                ("Downloads", summary_downloads.display().to_string()),
                ("Workers", workers_line),
                ("Log", log_path.display().to_string()),
            ];
            for (label, value) in rows.iter().filter(|(_, v)| !v.is_empty()) {
                reporter.log(&format!(
                    "  {} {}",
                    console::style(format!("{:<10}", label)).dim().for_stderr(),
                    value
                ));
            }
            reporter.log("");

            let stats = installer.run_pipelined().await?;
            reporter.finish();

            let installation_succeeded = stats.archives_manual == 0
                && stats.archives_failed == 0
                && stats.directives_failed == 0;
            let needs_downloads = stats.archives_manual > 0 || stats.archives_failed > 0;
            let elapsed = format_elapsed(install_started.elapsed());

            let headline = if installation_succeeded {
                console::style(format!("✓ Installation complete in {}", elapsed))
                    .green()
                    .bold()
            } else if needs_downloads {
                console::style(format!(
                    "! Installation paused after {}: some archives need attention",
                    elapsed
                ))
                .yellow()
                .bold()
            } else {
                console::style(format!(
                    "✗ Installation finished with errors after {}",
                    elapsed
                ))
                .red()
                .bold()
            };
            reporter.log("");
            reporter.log(&headline.for_stderr().to_string());
            let label = |text: &str| {
                console::style(format!("{:<10}", text))
                    .dim()
                    .for_stderr()
                    .to_string()
            };
            reporter.log(&format!(
                "  {} {} downloaded · {} already present · {} manual · {} failed",
                label("Downloads"),
                stats.archives_downloaded,
                stats.archives_skipped,
                stats.archives_manual,
                stats.archives_failed
            ));
            reporter.log(&format!(
                "  {} {} written · {} already up to date · {} failed",
                label("Files"),
                stats.directives_completed,
                stats.directives_skipped,
                stats.directives_failed
            ));
            reporter.log(&format!(
                "  {} {}",
                label("Location"),
                summary_output.display()
            ));
            reporter.log(&format!("  {} {}", label("Log"), log_path.display()));

            if !stats.manual_downloads.is_empty() {
                reporter.log("");
                reporter.log(&heading(&format!(
                    "Manual downloads needed ({}), save them to {}:",
                    stats.manual_downloads.len(),
                    summary_downloads.display()
                )));
                for (i, md) in stats.manual_downloads.iter().enumerate() {
                    reporter.log(&format!(
                        "  {:>2}. {} ({})",
                        i + 1,
                        md.name,
                        format_size(md.expected_size)
                    ));
                    reporter.log(&format!("      {}", md.url));
                    if let Some(ref prompt) = md.prompt {
                        reporter.log(&format!("      Note: {}", prompt));
                    }
                }
            }

            if !stats.failed_downloads.is_empty() {
                reporter.log("");
                reporter.log(&heading(&format!(
                    "Failed downloads ({}), download them manually to {}:",
                    stats.failed_downloads.len(),
                    summary_downloads.display()
                )));
                for (i, fd) in stats.failed_downloads.iter().enumerate() {
                    reporter.log(&format!("  {:>2}. {}", i + 1, fd.name));
                    reporter.log(&format!("      {}", fd.url));
                    reporter.log(&format!("      Error: {}", fd.error));
                }
            }

            if let Some(host) = &hosted_bridge {
                if installation_succeeded {
                    host.emit_install_completed(&stats, &resolved_game_dir);
                } else {
                    host.emit_install_failed(
                        &stats,
                        "Installation is incomplete; retry after resolving failed artifacts",
                    );
                }
            }

            if needs_downloads {
                reporter.log("");
                reporter.log("Run the same command again once these archives are in place.");
            } else if stats.directives_failed > 0 {
                reporter.log("");
                reporter.log("Some files failed to install; the log has the details.");
            }

            // Optional structured report for external tooling.
            if let Some(report_path) = report_json {
                let content = serde_json::to_string_pretty(&stats)
                    .context("Failed to serialize InstallStats")?;
                std::fs::write(&report_path, content).with_context(|| {
                    format!("Failed to write report to {}", report_path.display())
                })?;
                reporter.log(&format!(
                    "Wrote install report to {}",
                    report_path.display()
                ));
            }
        }

        Commands::Modlist { action } => {
            run_modlist_action(action, &cli_reporter).await?;
        }

        Commands::Fetch { url, output } => {
            run_fetch_command(&url, &output).await?;
        }

        Commands::Info { wabbajack_file } => {
            println!("Parsing {}...\n", wabbajack_file.display());

            let modlist = modlist::parse_wabbajack_file(&wabbajack_file)?;

            println!("=== Modlist Information ===");
            println!("Name:              {}", modlist.name);
            println!("Author:            {}", modlist.author);
            println!("Version:           {}", modlist.version);
            println!("Game:              {}", modlist.game_type);
            println!("Wabbajack Version: {}", modlist.wabbajack_version);
            println!(
                "NSFW:              {}",
                if modlist.is_nsfw { "Yes" } else { "No" }
            );
            println!();
            println!("Archives:          {}", modlist.archives.len());
            println!("Directives:        {}", modlist.directives.len());

            let mut type_counts = std::collections::HashMap::with_capacity(10);
            for directive in &modlist.directives {
                *type_counts.entry(directive.directive_type()).or_insert(0) += 1;
            }

            println!("\n=== Directives by Type ===");
            let mut counts: Vec<_> = type_counts.into_iter().collect();
            counts.sort_by(|a, b| b.1.cmp(&a.1));
            for (dtype, count) in counts {
                println!("{:>8}  {}", count, dtype);
            }

            let mut source_counts = std::collections::HashMap::with_capacity(10);
            for archive in &modlist.archives {
                let source_type = match &archive.state {
                    modlist::DownloadState::Nexus(_) => "Nexus",
                    modlist::DownloadState::Http(_) => "HTTP",
                    modlist::DownloadState::WabbajackCDN(_) => "WabbajackCDN",
                    modlist::DownloadState::GoogleDrive(_) => "GoogleDrive",
                    modlist::DownloadState::MediaFire(_) => "MediaFire",
                    modlist::DownloadState::Manual(_) => "Manual",
                    modlist::DownloadState::Mega(_) => "Mega",
                    modlist::DownloadState::GameFileSource(_) => "GameFile",
                };
                *source_counts.entry(source_type).or_insert(0) += 1;
            }

            println!("\n=== Download Sources ===");
            let mut counts: Vec<_> = source_counts.into_iter().collect();
            counts.sort_by(|a, b| b.1.cmp(&a.1));
            for (source, count) in counts {
                println!("{:>8}  {}", count, source);
            }
        }

        Commands::Fluorine { action } => {
            run_fluorine_action(action).await?;
        }
    }

    Ok(())
}

async fn run_fetch_command(url: &str, output: &std::path::Path) -> Result<()> {
    use std::sync::atomic::{AtomicU64, Ordering};

    println!("Fetching: {}", url);
    println!("Output:   {}", output.display());

    let downloader = downloaders::wabbajack_cdn::WabbajackCdnDownloader::new()?;
    let last_reported = Arc::new(AtomicU64::new(0));

    let bytes_written = downloader
        .download_with_progress(url, output, 0, move |downloaded, total| {
            if total == 0 {
                return;
            }

            let pct = downloaded.saturating_mul(100) / total;
            let last = last_reported.load(Ordering::Relaxed);
            if pct >= last.saturating_add(5) || downloaded == total {
                last_reported.store(pct, Ordering::Relaxed);
                eprintln!("{}% ({} / {} bytes)", pct, downloaded, total);
            }
        })
        .await?;

    println!("Done: {} ({} bytes)", output.display(), bytes_written);
    Ok(())
}

/// Make sure a Fluorine install is available, downloading the latest release
/// if not, then register `install_dir` as a portable instance.
async fn run_fluorine_action(action: FluorineAction) -> Result<()> {
    match action {
        FluorineAction::Status => {
            let settings = settings::Settings::load();
            let override_path = if settings.fluorine_path.is_empty() {
                None
            } else {
                Some(settings.fluorine_path.as_str())
            };

            match fluorine::detect(override_path) {
                Some(install) => println!(
                    "Detected:               {} (via {})",
                    install.binary.display(),
                    install.source
                ),
                None => println!(
                    "Detected:               (none — run `clf3 fluorine install` to fetch \
                     the latest release)"
                ),
            }
        }

        FluorineAction::Install { dest } => {
            println!("Downloading latest Fluorine release...");
            let path = fluorine::download_latest(dest).await?;
            println!("Installed Fluorine to: {}", path.display());
        }

        FluorineAction::Register {
            install_dir,
            make_current,
        } => {
            if !install_dir.exists() {
                anyhow::bail!(
                    "Install directory does not exist: {}",
                    install_dir.display()
                );
            }
            let ini = install_dir.join("ModOrganizer.ini");
            if !ini.exists() {
                eprintln!(
                    "Warning: {} has no ModOrganizer.ini — Fluorine may not show it",
                    install_dir.display()
                );
            }
            fluorine::register_portable_instance(&install_dir, make_current)?;
            println!(
                "Registered {} as a Fluorine portable instance{}",
                install_dir.display(),
                if make_current { " (current)" } else { "" }
            );
        }

        FluorineAction::Ensure { json } => {
            let install = ensure_fluorine_available().await?;
            if json {
                let payload = serde_json::json!({
                    "binary": install.binary.display().to_string(),
                    "source": install.source,
                });
                println!("{}", serde_json::to_string_pretty(&payload)?);
            } else {
                println!(
                    "Fluorine ready: {} (via {})",
                    install.binary.display(),
                    install.source
                );
            }
        }
    }
    Ok(())
}

/// Detect Fluorine; if missing, download the latest release. Returns the
/// resolved install. This explicit utility does NOT
/// touch Fluorine's QSettings file — useful as a "primer" called by external
/// launchers that just want the binary path.
async fn ensure_fluorine_available() -> Result<fluorine::FluorineInstall> {
    let settings = settings::Settings::load();
    let override_path = if settings.fluorine_path.is_empty() {
        None
    } else {
        Some(settings.fluorine_path.as_str())
    };

    if let Some(install) = fluorine::detect(override_path) {
        return Ok(install);
    }
    tracing::info!("Fluorine not detected — downloading the latest release");
    fluorine::download_latest(None).await?;
    fluorine::detect(override_path)
        .ok_or_else(|| anyhow::anyhow!("Downloaded Fluorine but could not detect the binary"))
}

/// Download a .wabbajack file from a URL into the CLF3 cache, returning the
/// resolved local path. Reuses cached files only after content verification.
async fn fetch_wabbajack_from_url(url: &str, details_to_stderr: bool) -> Result<PathBuf> {
    let detail = |message: String| {
        if details_to_stderr {
            eprintln!("{}", message);
        } else {
            println!("{}", message);
        }
    };

    let cache_dir = dirs::cache_dir()
        .unwrap_or_else(|| PathBuf::from("/tmp"))
        .join("clf3")
        .join("modlists");
    std::fs::create_dir_all(&cache_dir)?;

    let filename = cache_filename_from_wabbajack_url(url);
    let dest = cache_dir.join(&filename);

    detail("Checking/downloading a verified .wabbajack file...".to_string());
    let cdn = downloaders::wabbajack_cdn::WabbajackCdnDownloader::new()?;
    let pb = indicatif::ProgressBar::new(0);
    pb.set_style(
        indicatif::ProgressStyle::default_bar()
            .template("{msg} [{bar:40}] {bytes}/{total_bytes}")
            .expect("valid template")
            .progress_chars("=> "),
    );
    pb.set_message("Downloading / verifying");
    let pb_clone = pb.clone();
    cdn.download_with_progress(url, &dest, 0, move |downloaded, total| {
        if pb_clone.length() == Some(0) && total > 0 {
            pb_clone.set_length(total);
        }
        pb_clone.set_position(downloaded);
    })
    .await?;
    pb.finish_with_message("Verified");
    detail(format!("Verified .wabbajack file: {}", dest.display()));

    Ok(dest)
}

/// Derive a stable cache filename from a .wabbajack URL.
///
/// Wabbajack authored-files URLs usually look like
/// `Name.wabbajack_<release-uuid>`. Keep that UUID in the local cache name so
/// two releases of the same list do not collide and cause stale reuse.
fn cache_filename_from_wabbajack_url(url: &str) -> String {
    url.rsplit('/')
        .next()
        .filter(|s| !s.is_empty())
        .map(|s| {
            let decoded = urlencoded_decode(s);
            if let Some((name, uuid)) = decoded.split_once(".wabbajack_") {
                format!("{}_{}.wabbajack", name, uuid)
            } else if decoded.ends_with(".wabbajack") {
                decoded
            } else {
                format!("{}.wabbajack", decoded)
            }
        })
        .unwrap_or_else(|| "download.wabbajack".into())
}

/// Best-effort lookup: did the user pick this `output` directory from the
/// gallery? If exactly one `browser_list_paths` entry has the same
/// canonicalized install_dir, return its machine_name.
fn derive_machine_name_from_settings(
    settings: &settings::Settings,
    output: &std::path::Path,
) -> Option<String> {
    let canonical = output
        .canonicalize()
        .unwrap_or_else(|_| output.to_path_buf());
    let mut matches: Vec<&String> = Vec::new();
    for (machine_name, paths) in &settings.browser_list_paths {
        if paths.install_dir.is_empty() {
            continue;
        }
        let candidate = std::path::Path::new(&paths.install_dir);
        let canon_candidate = candidate
            .canonicalize()
            .unwrap_or_else(|_| candidate.to_path_buf());
        if canon_candidate == canonical {
            matches.push(machine_name);
        }
    }
    if matches.len() == 1 {
        Some(matches[0].clone())
    } else {
        None
    }
}

/// Top-level dispatcher for `clf3 modlist <action>`.
async fn run_modlist_action(action: ModlistAction, cli_reporter: &Arc<CliReporter>) -> Result<()> {
    match action {
        ModlistAction::Check { name, json } => run_modlist_check(name, json).await,
        ModlistAction::Update { name, yes } => run_modlist_update(name, yes, cli_reporter).await,
    }
}

/// `clf3 modlist check`: report which installs have a newer gallery version.
async fn run_modlist_check(name: Option<String>, json: bool) -> Result<()> {
    let settings = settings::Settings::load();
    let installs = modlist::update::discover_installs(&settings);

    let mut browser = modlist::ModlistBrowser::new()?;
    browser
        .fetch_modlists()
        .await
        .context("Failed to fetch modlist gallery")?;
    let gallery = browser.modlists();

    let filtered: Vec<modlist::update::InstallRecord> = match &name {
        Some(q) => {
            let machine_name = modlist::update::resolve_query(q, gallery, &installs)?;
            installs
                .iter()
                .filter(|i| i.machine_name == machine_name)
                .cloned()
                .collect()
        }
        None => installs.clone(),
    };

    if filtered.is_empty() {
        if let Some(q) = &name {
            anyhow::bail!(
                "No tracked install for '{}'. Try `clf3 install <wabbajack> ...` first.",
                q
            );
        }
    }

    let reports = modlist::update::build_update_reports(&filtered, gallery);

    if json {
        println!("{}", serde_json::to_string_pretty(&reports)?);
    } else {
        print!("{}", modlist::update::format_table(&reports));
    }
    Ok(())
}

/// `clf3 modlist update <name>`: re-install the modlist against the latest
/// gallery version, reusing the original install and downloads directories.
async fn run_modlist_update(
    name: String,
    yes: bool,
    cli_reporter: &Arc<CliReporter>,
) -> Result<()> {
    let settings = settings::Settings::load();
    let installs = modlist::update::discover_installs(&settings);

    let mut browser = modlist::ModlistBrowser::new()?;
    browser
        .fetch_modlists()
        .await
        .context("Failed to fetch modlist gallery")?;
    let gallery = browser.modlists();

    let machine_name = modlist::update::resolve_query(&name, gallery, &installs)?;
    let record = installs
        .iter()
        .find(|r| r.machine_name == machine_name)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "Modlist '{}' resolves to '{}' but is not tracked by CLF3. \
                 Run `clf3 install` once to register it.",
                name,
                machine_name
            )
        })?;
    let metadata = gallery
        .iter()
        .find(|m| m.machine_name == machine_name)
        .ok_or_else(|| anyhow::anyhow!("Modlist '{}' is not in the gallery", machine_name))?;

    let install_dir = record
        .install_dir
        .clone()
        .ok_or_else(|| anyhow::anyhow!("No install directory recorded for '{}'", machine_name))?;
    let downloads_dir = record
        .downloads_dir
        .clone()
        .ok_or_else(|| anyhow::anyhow!("No downloads directory recorded for '{}'", machine_name))?;

    if !install_dir.exists() {
        anyhow::bail!(
            "Install directory does not exist: {} (was the drive unmounted?)",
            install_dir.display()
        );
    }

    let cmp =
        modlist::install_manifest::compare_versions(&record.installed_version, &metadata.version);
    println!(
        "Modlist:  {} ({})",
        if metadata.title.is_empty() {
            machine_name.as_str()
        } else {
            metadata.title.as_str()
        },
        machine_name
    );
    println!(
        "Installed: {}",
        if record.installed_version.is_empty() {
            "<unknown>"
        } else {
            record.installed_version.as_str()
        }
    );
    println!("Latest:    {}", metadata.version);
    println!("Verdict:   {:?}", cmp);
    println!("Install dir:    {}", install_dir.display());
    println!("Downloads dir:  {}", downloads_dir.display());
    println!();

    if matches!(cmp, modlist::VersionCmp::Equal | modlist::VersionCmp::Older) {
        println!(
            "Nothing to do — installed version {} is at or ahead of gallery {}.",
            record.installed_version, metadata.version
        );
        if !yes {
            return Ok(());
        }
        println!("(--yes given — re-running anyway.)");
    }

    if !yes {
        println!(
            "Proceed to re-run the installer against {}? Re-run with --yes to skip this prompt.",
            install_dir.display()
        );
        anyhow::bail!("Update aborted (confirmation required — pass --yes to proceed)");
    }

    let download_url = metadata
        .download_url()
        .ok_or_else(|| anyhow::anyhow!("Gallery entry for '{}' has no download URL", machine_name))?
        .to_string();
    println!("Fetching latest .wabbajack from {} ...", download_url);
    let wabbajack_path = fetch_wabbajack_from_url(&download_url, false).await?;

    // Resolve API keys + game dir like the normal install path.
    let nexus_oauth_token = std::env::var("NEXUS_OAUTH_TOKEN")
        .ok()
        .filter(|token| !token.trim().is_empty());
    let nexus_key = if settings.nexus_api_key.is_empty() {
        std::env::var("NEXUS_API_KEY").ok()
    } else {
        Some(settings.nexus_api_key.clone())
    }
    .or_else(|| nexus_oauth_token.as_ref().map(|_| String::new()))
    .ok_or_else(|| {
        anyhow::anyhow!(
            "Nexus API key or OAuth token required. Set an API key with `clf3 set-api-key YOUR_KEY` or export NEXUS_OAUTH_TOKEN"
        )
    })?;

    let game_dir = match auto_detect_game_dir(&wabbajack_path) {
        Some((p, store)) => {
            println!("Auto-detected game directory: {} ({})", p.display(), store);
            p
        }
        None => anyhow::bail!(
            "Could not auto-detect a game directory with matching files. \
             Run `clf3 install <wabbajack> ...` directly with --game to override."
        ),
    };

    let thread_count = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);

    let patch_cache_dir = if settings.patch_cache_dir.is_empty() {
        None
    } else {
        Some(PathBuf::from(&settings.patch_cache_dir))
    };

    let config = InstallConfig {
        wabbajack_path,
        output_dir: install_dir.clone(),
        downloads_dir: downloads_dir.clone(),
        game_dir,
        nexus_api_key: nexus_key,
        nexus_oauth_token,
        max_concurrent_downloads: thread_count,
        max_install_workers: thread_count,
        max_parallel_bsa_archives: 1,
        max_parallel_7z_archives: thread_count,
        patch_cache_dir,
        progress_callback: None,
        reporter: cli_reporter.clone() as Arc<dyn ProgressReporter>,
        loverslab_email: settings.loverslab_email.clone(),
        loverslab_password: settings.loverslab_password.clone(),
        extract_strategy: installer::ExtractStrategy::Streaming,
        machine_name: Some(machine_name.clone()),
        wabbajack_url: Some(download_url),
        hosted_download_provider: None,
        cancellation_token: tokio_util::sync::CancellationToken::new(),
    };

    let mut installer = Installer::new(config)?;
    let stats = installer.run_pipelined().await?;

    let installation_succeeded =
        stats.archives_manual == 0 && stats.archives_failed == 0 && stats.directives_failed == 0;

    // Mirror the fresh-install summary so the terminal — not just the log
    // file — shows *why* an update failed (which archive, which URL, which
    // error). Without this, the bail! below only carries counts.
    if !stats.manual_downloads.is_empty() {
        println!(
            "\n=== Manual Downloads Needed ({}) ===",
            stats.manual_downloads.len()
        );
        for (i, md) in stats.manual_downloads.iter().enumerate() {
            println!("{}. {}", i + 1, md.name);
            println!("   URL: {}", md.url);
            println!("   Size: {} bytes", md.expected_size);
            if let Some(ref prompt) = md.prompt {
                println!("   Note: {}", prompt);
            }
        }
    }

    if !stats.failed_downloads.is_empty() {
        println!(
            "\n=== Failed Downloads ({}) ===",
            stats.failed_downloads.len()
        );
        for (i, fd) in stats.failed_downloads.iter().enumerate() {
            println!("{}. {}", i + 1, fd.name);
            println!("   URL: {}", fd.url);
            println!("   Error: {}", fd.error);
        }
    }

    if installation_succeeded {
        println!(
            "\nUpdate complete: '{}' is now at version {}.",
            machine_name, metadata.version
        );
    } else {
        anyhow::bail!(
            "Update incomplete ({} manual, {} failed, {} directive failures). \
             Existing manifest left untouched — re-run after fixing issues.",
            stats.archives_manual,
            stats.archives_failed,
            stats.directives_failed
        );
    }
    Ok(())
}

/// Try to auto-detect the game installation directory from the modlist's game type.
///
/// Strategy:
/// 1. Parse modlist header to get `game_type`.
/// 2. Look up that game_type in `KNOWN_GAMES` to get Steam + (optional) GOG IDs.
/// 3. Try Steam install first. If game files hash-match → return (path, "Steam").
/// 4. Fall back to Heroic/GOG if available. Hash-match → return (path, "Heroic/GOG").
/// 5. If any install exists but hashes mismatch, log the diagnostic and keep
///    trying the next candidate.
/// 6. Last resort: return the first install that *exists* even if hashes can't
///    be checked (e.g. modlist has no GameFileSource entries at all — common
///    for Cyberpunk/Witcher3/BG3). Prefer Steam in this case.
///
/// Returns `(install_path, store_label)` for display.
fn auto_detect_game_dir(wabbajack_path: &std::path::Path) -> Option<(PathBuf, &'static str)> {
    use installer::game_preflight::check_game_files_from_modlist;

    let modlist = modlist::parse_wabbajack_file(wabbajack_path).ok()?;

    // Collect every KnownGame entry that maps to this Wabbajack game_type —
    // canonical + store variants (e.g. Fallout 3 + Fallout 3 GOTY share the
    // Bethesda registry path but have distinct Steam app IDs).
    let variants = game_finder::variants_for_wabbajack_type(&modlist.game_type);
    if variants.is_empty() {
        tracing::warn!(
            "Unknown Wabbajack game_type='{}'; can't auto-detect a game directory.",
            modlist.game_type
        );
        return None;
    }

    // Build an ordered candidate list: every Steam variant first (canonical
    // app ID before GOTY/store reissues), then every Heroic/GOG variant.
    let mut candidates: Vec<(PathBuf, &'static str)> = Vec::new();
    let mut tried_steam_ids: Vec<&'static str> = Vec::new();
    let mut tried_gog_ids: Vec<&'static str> = Vec::new();

    for g in &variants {
        tried_steam_ids.push(g.steam_app_id);
        if let Some(p) = game_finder::find_game_install_path(g.steam_app_id) {
            // Distinguish the canonical Steam entry from a store variant in
            // the log so the user can tell which appmanifest matched.
            let label: &'static str = if g.wabbajack_type.is_some() {
                "Steam"
            } else {
                "Steam (variant)"
            };
            candidates.push((p, label));
        }
    }

    let heroic_games = game_finder::detect_heroic_games();
    for g in &variants {
        if let Some(gog_app_id) = g.gog_app_id {
            tried_gog_ids.push(gog_app_id);
            for hg in &heroic_games {
                if hg.app_id == gog_app_id {
                    candidates.push((hg.install_path.clone(), "Heroic/GOG"));
                }
            }
        }
    }

    if candidates.is_empty() {
        tracing::warn!(
            "No installed game directory found for game_type='{}' \
             (tried Steam IDs {:?}, GOG IDs {:?}). \
             Install the game via Steam/Heroic or pass --game PATH.",
            modlist.game_type,
            tried_steam_ids,
            tried_gog_ids
        );
        return None;
    }

    // Hash-verify each candidate against the modlist's GameFileSource entries.
    let mut first_fallback: Option<(PathBuf, &'static str)> = None;

    for (path, store) in &candidates {
        let report = check_game_files_from_modlist(&modlist, path);

        if report.total == 0 {
            // Modlist has no pinned game files — any install for the right
            // game works. Remember the first such candidate (Steam wins due
            // to ordering) and keep scanning in case a later candidate also
            // has no pins; the first one still wins.
            if first_fallback.is_none() {
                first_fallback = Some((path.clone(), store));
            }
            continue;
        }

        if report.all_ok() {
            tracing::info!(
                "Game file preflight passed on {} candidate: {}",
                store,
                path.display()
            );
            // Hosted stdout is reserved for the JSON protocol.
            eprintln!(
                "Game file preflight passed on {} candidate: {}",
                store,
                path.display()
            );
            return Some((path.clone(), store));
        }

        // Preflight failed on this candidate. Log the per-file detail so the
        // log file shows what's actually wrong (missing files vs. hash drift
        // from a game update) — counts alone aren't actionable.
        tracing::warn!(
            "Skipping {} install at {} — preflight failed ({} missing, {} mismatch of {})",
            store,
            path.display(),
            report.missing().len(),
            report.mismatched().len(),
            report.total
        );
        for line in report.format_summary().lines() {
            tracing::warn!("{}", line);
        }
        eprintln!(
            "Skipping {} install at {}: {} file(s) missing, {} hash mismatch (of {}). \
             Per-file detail logged. Trying next candidate...",
            store,
            path.display(),
            report.missing().len(),
            report.mismatched().len(),
            report.total
        );
    }

    if first_fallback.is_none() {
        tracing::warn!(
            "All candidate game directories failed the game-file preflight for \
             modlist '{}' (game_type='{}'). The game is likely on the wrong version \
             or has files removed — restore vanilla and re-run, or pass --game PATH.",
            modlist.name,
            modlist.game_type
        );
    }

    // All hash-gated candidates failed. Fall back to the first install that
    // had no game files to pin (if any).
    first_fallback
}

/// Simple percent-decoding for URL filenames (e.g. %20 -> space).
fn urlencoded_decode(s: &str) -> String {
    let mut result = String::with_capacity(s.len());
    let mut chars = s.bytes();
    while let Some(b) = chars.next() {
        if b == b'%' {
            let hi = chars.next().and_then(|c| (c as char).to_digit(16));
            let lo = chars.next().and_then(|c| (c as char).to_digit(16));
            if let (Some(h), Some(l)) = (hi, lo) {
                result.push((h * 16 + l) as u8 as char);
            }
        } else {
            result.push(b as char);
        }
    }
    result
}

/// "1h02m03s" / "4m05s" / "12s".
fn format_elapsed(d: std::time::Duration) -> String {
    let secs = d.as_secs();
    let (h, m, s) = (secs / 3600, (secs / 60) % 60, secs % 60);
    if h > 0 {
        format!("{}h{:02}m{:02}s", h, m, s)
    } else if m > 0 {
        format!("{}m{:02}s", m, s)
    } else {
        format!("{}s", s)
    }
}

/// Binary-unit size, e.g. "1.2 GiB".
fn format_size(bytes: u64) -> String {
    const UNITS: &[&str] = &["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = bytes as f64;
    let mut idx = 0;
    while value >= 1024.0 && idx + 1 < UNITS.len() {
        value /= 1024.0;
        idx += 1;
    }
    if idx == 0 {
        format!("{} B", bytes)
    } else {
        format!("{:.1} {}", value, UNITS[idx])
    }
}

#[cfg(test)]
mod tests {
    use super::cache_filename_from_wabbajack_url;

    #[test]
    fn authored_file_cache_name_keeps_release_uuid() {
        let url = "https://authored-files.wabbajack.org/Wasteland%20of%20Depravity.wabbajack_63571769-45e6-418e-a643-79d64d5ac98d";

        assert_eq!(
            cache_filename_from_wabbajack_url(url),
            "Wasteland of Depravity_63571769-45e6-418e-a643-79d64d5ac98d.wabbajack"
        );
    }

    #[test]
    fn plain_wabbajack_cache_name_stays_readable() {
        assert_eq!(
            cache_filename_from_wabbajack_url("https://example.test/modlists/Foo%20Bar.wabbajack"),
            "Foo Bar.wabbajack"
        );
    }
}
