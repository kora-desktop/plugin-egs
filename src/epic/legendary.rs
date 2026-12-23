//! This is the legendary module responsible for common functionality within legendary, such as getting status and authentication
use super::{
    common::{execute_legendary_handle_auth_raw, execute_legendary_handle_auth_secret},
    config::LegendaryConfig,
    models::{
        LegendaryEula, LegendaryGameManifestPrerequisites, LegendaryLaunchParams,
        LegendaryUplayStatus,
    },
};
use crate::{
    epic::{
        common::{
            check_invalid_legendary_response, execute_legendary_handle_auth_json, parse_size,
            read_local_game_info, read_metadata_from_cache, require_legendary,
            EPIC_MAX_WRITER_QUEUE_EMPTY_ERROR_COUNT,
        },
        constants::LANG_CONFIG_VALUES,
        download_process::{Download, DownloadProcess, StopLimits},
        models::{
            DownloadSizeType, LegendaryGameInfo, LegendaryGameListInfo,
            LegendaryInstalledGameResponse, LegendarySandboxType,
        },
    },
    plugin::{
        cloud_save_provider::CloudSaveProviderSignals, errors::PluginError,
        library_provider::LibraryProviderSignals,
    },
    types::{
        app::{
            AppEulaInformation, DownloadStage, InstallOption, LaunchOption, LaunchType, Platform,
        },
        cloud_sync::{CloudPath, CloudSyncFailed, CloudSyncOperation, CloudSyncProgress},
        results::{EmptyResult, ResultWithError},
    },
    utils::{
        child::{command, command_sync, deserialize_json, stream_process_output, OutputLine},
        strings::regex_capture,
        system::{bytes_to_megabytes, megabytes_to_bytes},
    },
};
use chrono::NaiveDateTime;
use log::info;
use parking_lot::Mutex;
use regex::Regex;
use std::collections::HashMap;
use std::{path::Path, process::Stdio};
use std::{path::PathBuf, time::Duration};
use tokio::{
    process::Command,
    sync::mpsc::Receiver,
    time::{timeout, Instant},
};
use tokio_util::sync::CancellationToken;
use zbus::{object_server::SignalEmitter, DBusError};

/// How long legendary may say nothing between a finished DLC and the next one
const QUIET_AFTER_FINISH: Duration = Duration::from_secs(5 * 60);
/// The line that Legendary writes between a game that is installed and its DLCs
const DLCS_FOLLOW: &str = "The following DLCs are available for this game";

lazy_static::lazy_static! {
    // Progress match regex
    static ref DOWNLOADED_SIZE_REGEX: Regex = Regex::new(r"Downloaded: (\d+\.\d+)").unwrap();
    static ref WRITTEN_SIZE_REGEX: Regex = Regex::new(r"Written: (\d+\.\d+)").unwrap();

    static ref VERIFICATION_PROGRESS_REGEX: Regex = Regex::new(r"Verification progress:.*\((\d+\.?\d*)%").unwrap();
    static ref VERIFYING_LARGE_FILE_REGEX: Regex = Regex::new(r"Verifying large file .* (\d+\.?\d*)% \(\d+\.?\d+?\/(\d+\.?\d+?)").unwrap();

    // Success match regex, this means the download finished or there was nothing to download
    static ref SUCCESS_REGEX: Regex = Regex::new(
        r"(Finished installation process|the game is either already up to date or has not changed)"
    )
    .unwrap();

    // Not authed error match regex, also matches if the user is not connected to the internet
    static ref NOT_AUTHED_ERROR_REGEX: Regex =
        Regex::new(r"(No saved credentials|Login failed!)").unwrap();

    // No internet during download error match regex
    pub static ref NO_INTERNET_ERROR_REGEX: Regex =
        Regex::new(r"Max retries exceeded with url").unwrap();
}

fn sync_failure(
    app_id: &str,
    operation: &CloudSyncOperation,
    conflict: bool,
    local: u64,
    remote: u64,
) -> CloudSyncFailed {
    let error = if conflict {
        PluginError::CloudConflict
    } else {
        match operation {
            CloudSyncOperation::Upload => PluginError::CloudFileUpload,
            CloudSyncOperation::Download => PluginError::CloudFileDownload,
        }
    };
    CloudSyncFailed {
        app_id: app_id.to_owned(),
        error: error.name().to_string(),
        local,
        remote,
        usage: 0,
        quota: 0,
        sync_state: operation.clone(),
    }
}

/// How long moving a game waits for its stopped download, as long as a stop took before
const MOVE_PATIENCE: Duration = Duration::from_secs(10);

lazy_static::lazy_static! {
    /// Whether owned apps are being fetched
    pub static ref FETCHING_APPS: Mutex<bool> = Mutex::new(false);
    static ref SAVE_DATES_REGEX: Regex = Regex::new(r"save date: (\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})").unwrap();
    static ref MOVE_CANCELLATION_TOKEN: Mutex<Option<CancellationToken>> = Mutex::default();
    static ref DOWNLOAD: DownloadProcess = DownloadProcess::new(StopLimits::default());
}

#[derive(Clone)]
pub struct Legendary {
    config: LegendaryConfig,
}

impl Legendary {
    pub fn new(config: Option<LegendaryConfig>) -> Self {
        Self {
            config: config.unwrap_or_else(LegendaryConfig::new),
        }
    }

    /// Authorize user to legendary using a webview
    pub async fn auth(&self, authorization_code: Option<String>) -> EmptyResult {
        require_legendary(&self.config.legendary_command).await?;

        // Delete existing credentials
        self.logout().await?;

        // Get exchange token from webview or request
        let Some(code) = authorization_code else {
            log::error!("No authorization code submitted for epic login");
            return Err(PluginError::AuthenticationError.into());
        };

        let (_, res) = execute_legendary_handle_auth_secret(
            self.config.legendary_command.clone(),
            ["auth", "--code", code.as_str()],
        )
        .await?;
        let username = res
            .split("Successfully logged in as")
            .last()
            .unwrap_or_default()
            .split('"')
            .nth(1)
            .unwrap_or_default();

        info!("Authorized legendary for username:{}", username);

        Ok(())
    }

    /// Closes the epic client and removes the saved user's epic credentials
    pub async fn logout(&self) -> EmptyResult {
        log::info!("Logging out of legendary");
        execute_legendary_handle_auth_raw(
            self.config.legendary_command.clone(),
            ["auth", "--delete"],
        )
        .await?;
        Ok(())
    }

    /// Directly performs the sync
    pub async fn perform_cloud_sync(
        &self,
        emitter: &SignalEmitter<'_>,
        app_id: &str,
        operation: CloudSyncOperation,
        path: &CloudPath,
        conflict_resolution: bool,
    ) -> EmptyResult {
        info!(
            "Legendary cloud sync operation:{:?} called for provider_app_id:{}",
            operation, app_id
        );

        let mut command = Command::new(&self.config.legendary_command);
        let mut command = command
            .args(["sync-saves", app_id, "--save-path", &path.path, "-y"])
            .stderr(Stdio::piped());

        match (&operation, conflict_resolution) {
            (CloudSyncOperation::Download, false) => command = command.arg("--skip-upload"),
            (CloudSyncOperation::Upload, false) => command = command.arg("--skip-download"),
            (CloudSyncOperation::Download, true) => command = command.arg("--force-download"),
            (CloudSyncOperation::Upload, true) => command = command.arg("--force-upload"),
        }

        let output = match command.output().await {
            Ok(output) => output,
            Err(err) => {
                emitter
                    .cloud_save_sync_failed(sync_failure(app_id, &operation, false, 0, 0))
                    .await
                    .ok();
                return Err(err.into());
            }
        };
        let text = format!(
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        log::debug!("Cloud sync legendary output: {text}");
        let conflict = text.contains("is in conflict")
            || (operation == CloudSyncOperation::Upload
                && text.contains("Save game downloading is disabled, skipping"))
            || (operation == CloudSyncOperation::Download
                && text.contains("Save game uploading is disabled, skipping"));
        let logged_error = text
            .lines()
            .any(|line| line.starts_with("ERROR:") || line.contains("] ERROR:"));
        if conflict || logged_error || !output.status.success() {
            let mut dates = SAVE_DATES_REGEX.captures_iter(&text).filter_map(|capture| {
                NaiveDateTime::parse_from_str(&capture[1], "%Y-%m-%d %H:%M:%S")
                    .ok()
                    .map(|date| date.and_utc().timestamp().max(0) as u64)
            });
            let remote = dates.next().unwrap_or(0);
            let local = dates.next().unwrap_or(0);
            let failure = sync_failure(app_id, &operation, conflict, local, remote);
            let error = failure.error.clone();
            emitter.cloud_save_sync_failed(failure).await.ok();
            return Err(format!(
                "{error}: Legendary sync-saves did not complete ({})",
                output.status
            )
            .into());
        }
        if operation == CloudSyncOperation::Download {
            command_sync().await;
        }
        emitter
            .cloud_save_sync_progressed(CloudSyncProgress {
                app_id: app_id.to_owned(),
                progress: 100.0,
                sync_state: operation,
            })
            .await?;
        Ok(())
    }

    /// Gets the info about a certain app using the legendary client
    pub async fn info(&self, app_id: &str, offline: bool) -> ResultWithError<LegendaryGameInfo> {
        info!("Legendary game info called for app:{}", app_id);
        let mut args = vec!["info", app_id, "--json"];
        if offline {
            args.push("--offline");
        }
        let (stdout, stderr, _status) = command(&self.config.legendary_command, args).await?;
        check_invalid_legendary_response(&stdout)?;
        check_invalid_legendary_response(&stderr)?;

        deserialize_json(stdout)
    }

    /// Return the command line and arguments used to launch a game
    pub async fn get_launch_parameters(
        &self,
        app_id: &str,
        params: HashMap<String, zbus::zvariant::Value<'_>>,
    ) -> ResultWithError<LegendaryLaunchParams> {
        let mut args: Vec<&str> = Vec::from([
            "launch",
            app_id,
            "--json",
            "--dry-run",
            "--skip-version-check",
            "--no-wine",
        ]);
        if let Some(language) = params
            .get("language")
            .and_then(|language| language.downcast_ref::<&str>().ok())
        {
            if let Some(config_value) = LANG_CONFIG_VALUES.get(language) {
                args.push("--language");
                args.push(config_value);
            }
        }
        if let Some(value) = params.get("offline") {
            if value.downcast_ref::<bool>().is_ok_and(|offline| offline) {
                args.push("--offline");
            }
        }
        let (stdout, stderr, _status) = command(&self.config.legendary_command, args).await?;

        check_invalid_legendary_response(&stdout)?;
        check_invalid_legendary_response(&stderr)?;

        deserialize_json(stdout)
    }

    /// Return launch options for a game
    pub async fn get_launch_options(
        &self,
        app_id: String,
        params: HashMap<String, zbus::zvariant::Value<'_>>,
    ) -> ResultWithError<Vec<LaunchOption>> {
        let launch_params = self.get_launch_parameters(&app_id, params).await?;
        // The extra launch options are in legendary's metadata cache, read without starting it.
        let extra_options = match read_local_game_info(&app_id).await {
            Ok(info) => info.launch_options,
            Err(_) => self.info(&app_id, true).await?.game.launch_options,
        };
        let mut launch_options: Vec<LaunchOption> = Vec::new();

        let options_iter: Vec<String> = launch_params
            .game_parameters
            .iter()
            .chain(&launch_params.egl_parameters)
            .chain(&launch_params.user_parameters)
            .cloned()
            .collect();

        let game_executable = PathBuf::from(launch_params.game_directory)
            .join(launch_params.game_executable)
            .to_string_lossy()
            .to_string();

        let arguments = shlex::try_join(options_iter.iter().map(|s| s.as_str()))?;
        launch_options.push(LaunchOption {
            description: "Launch".to_string(),
            executable: game_executable.clone(),
            arguments: arguments.clone(),
            working_directory: launch_params.working_directory.clone(),
            environment: [].to_vec(),
            launch_type: LaunchType::Game,
            hardware_tags: [].to_vec(),
        });

        let _: Vec<_> = extra_options
            .iter()
            .map(|launch_option| {
                let options = shlex::split(&launch_option.parameters).unwrap_or_default();
                let launch_option_iter = options_iter.iter().chain(&options).map(|s| s.as_str());
                let launch_option_arguments = match shlex::try_join(launch_option_iter) {
                    Ok(opts) => opts,
                    Err(err) => {
                        log::error!("Failed to join launch options {err}");
                        String::new()
                    }
                };

                launch_options.push(LaunchOption {
                    description: launch_option.name.clone(),
                    executable: game_executable.clone(),
                    arguments: launch_option_arguments,
                    working_directory: "".to_string(),
                    environment: [].to_vec(),
                    launch_type: LaunchType::Game,
                    hardware_tags: [].to_vec(),
                })
            })
            .collect();
        Ok(launch_options)
    }

    /// Return prerequisites for a game
    pub async fn get_prerequisites(
        &self,
        app_id: &str,
    ) -> ResultWithError<Option<LegendaryGameManifestPrerequisites>> {
        let game_info = self.info(app_id, true).await?;
        Ok(game_info
            .manifest
            .and_then(|manifest| manifest.prerequisites))
    }

    /// Download a game
    pub async fn install(
        &self,
        app_id: String,
        base_path: String,
        options: InstallOption,
        emitter: SignalEmitter<'_>,
    ) -> ResultWithError<()> {
        let cached_meta = read_metadata_from_cache(&app_id).await?;
        let asset_infos = cached_meta
            .asset_infos
            .get(&Platform::Windows.to_string())
            .cloned()
            .unwrap_or_default();
        let asset = asset_infos.iter().find(|asset_info| {
            let asset_namespace = cached_meta.namespaces.get(&asset_info.namespace);
            if let Some(branch) = &options.branch {
                asset_namespace.is_some_and(|n| n.sandbox_name == *branch)
            } else {
                asset_namespace.is_some_and(|n| n.sandbox_type == LegendarySandboxType::Public)
            }
        });
        let Some(asset) = asset.or_else(|| asset_infos.first()) else {
            return Err(PluginError::DownloadFailed.to_string().into());
        };
        let version = asset.build_version.clone();

        let folder_name = cached_meta.get_install_folder();

        let game_info: LegendaryGameInfo = self.info(&app_id, false).await?;
        let mut arguments: Vec<String> = vec![
            "install".to_owned(),
            app_id.to_string(),
            "--yes".to_owned(),
            "--with-dlcs".to_owned(),
            "--skip-sdl".to_owned(),
            "--namespace".to_owned(),
            asset.namespace.clone(),
        ];

        // base_path is optional in the context of updates
        if !base_path.is_empty() {
            arguments.push("--base-path".to_owned());
            arguments.push(base_path.clone());
            arguments.push("--folder-name".to_owned());
            arguments.push(folder_name.clone());
        };

        // Use file cache instead of memory cache to lower tmpfs requirements
        arguments.push("--read-files".to_owned());

        // Check if verifying game files // FIXME
        if options.verify == Some(true) {
            arguments[0] = "repair".to_owned();
            arguments.push("--repair-and-update".to_owned());
        }

        if let Some(language) = options.language.clone() {
            game_info
                .get_install_tags_for_language(language)
                .iter()
                .for_each(|tag| {
                    arguments.push("--install_tag".to_owned());
                    arguments.push(tag.to_owned())
                });
        }

        // Execute legendary command
        let mut command = Command::new(&self.config.legendary_command);
        command.args(arguments);
        let (stdout, stderr, download) = DOWNLOAD.start(&app_id, &mut command).await?;
        let emitter = emitter.into_owned();
        let install_directory = Path::new(&base_path).join(folder_name);
        let total_download_size = game_info.get_download_size();
        let language = options.language.unwrap_or("en-US".into());
        tokio::spawn(async move {
            let _ = LibraryProviderSignals::install_started(
                &emitter,
                app_id.clone(),
                version,
                install_directory.to_str().unwrap().to_owned(),
                total_download_size,
                false,
                "windows".to_owned(),
                language,
            )
            .await;
            let rx = stream_process_output(stdout, stderr);

            let result = report_download(&game_info, rx, emitter, &download).await;
            DOWNLOAD.finish(&download).await;
            result
        });

        Ok(())
    }

    /// Stops the download. Returns once nothing writes to the game's files any more.
    pub async fn pause_download(&self) {
        log::info!("Pausing download");
        if DOWNLOAD.stop().await {
            log::info!("Download paused");
        } else {
            log::info!("No download to pause");
        }
    }

    /// Makes sure no download writes to the files of a game that is about to move.
    pub async fn end_download_to_move(&self, app_id: &str) {
        DOWNLOAD.end(app_id, MOVE_PATIENCE).await;
    }

    /// Imports a game into legendary
    pub async fn import(&self, app_id: &str, install_folder: &str) -> EmptyResult {
        info!("Legendary import game called for app:{}", app_id);

        let (stdout, stderr, status) = command(
            &self.config.legendary_command,
            [
                "import",
                app_id,
                install_folder,
                "--with-dlcs",
                "--disable-check",
            ],
        )
        .await?;

        check_invalid_legendary_response(&stdout)?;
        check_invalid_legendary_response(&stderr)?;

        if status != 0
            || (!stderr.contains("has been imported")
                && !stderr.contains("Game is already installed"))
        {
            log::error!("Error occurred when importing app, status:{status}, stderr:{stderr:?}");
            return Err("Error while importing Epic app".into());
        }

        Ok(())
    }

    pub async fn get_installed_apps(&self) -> ResultWithError<Vec<LegendaryInstalledGameResponse>> {
        self.list_installed(&["list-installed", "--check-updates", "--json"])
            .await
    }

    /// What Legendary has recorded, without asking Epic's servers
    pub async fn get_recorded_apps(&self) -> ResultWithError<Vec<LegendaryInstalledGameResponse>> {
        self.list_installed(&["list-installed", "--json"]).await
    }

    async fn list_installed(
        &self,
        arguments: &[&str],
    ) -> ResultWithError<Vec<LegendaryInstalledGameResponse>> {
        let (stdout, stderr, status) = command(&self.config.legendary_command, arguments).await?;

        check_invalid_legendary_response(&stdout)?;
        check_invalid_legendary_response(&stderr)?;

        if status != 0 {
            log::error!(
                "Error occurred when listing installed apps, status:{status}, stderr:{stderr:?}"
            );
            return Err("Error while listing Epic apps".into());
        }
        //Parse JSON output
        let installed_apps: Vec<LegendaryInstalledGameResponse> = serde_json::from_str(&stdout)?;
        Ok(installed_apps)
    }

    pub async fn get_apps(&self) -> ResultWithError<Vec<LegendaryGameListInfo>> {
        log::info!("Fetching owned apps for Epic");
        let response: Vec<LegendaryGameListInfo> = execute_legendary_handle_auth_json(
            self.config.legendary_command.clone(),
            ["list", "--json"],
        )
        .await?;
        Ok(response.into_iter().collect::<Vec<LegendaryGameListInfo>>())
    }

    pub async fn get_installed_apps_versions(
        &self,
        apps: &[LegendaryInstalledGameResponse],
    ) -> ResultWithError<Vec<(String, String)>> {
        let mut new_versions = Vec::new();
        for app in apps {
            let cached_data = read_metadata_from_cache(&app.app_name).await?;
            if let Some(app_assets) = cached_data.asset_infos.get(&app.platform) {
                let asset = match &app.namespace {
                    Some(ns) => app_assets.iter().find(|a| a.namespace == *ns),
                    None => app_assets.first(),
                };
                if let Some(asset) = asset {
                    if asset.build_version != app.version {
                        new_versions.push((app.app_name.clone(), asset.build_version.clone()))
                    }
                }
            }
        }

        Ok(new_versions)
    }

    /// Move an app to another drive
    pub async fn move_app_to_drive(&self, app_id: &str, dest_path: &str) -> EmptyResult {
        execute_legendary_handle_auth_raw(
            self.config.legendary_command.clone(),
            ["move", app_id, dest_path, "--skip-move"],
        )
        .await?;
        Ok(())
    }

    // Returns only unaccepted EULAs fetched from Epic API
    pub async fn get_eulas(&self, app_id: &str) -> ResultWithError<Vec<AppEulaInformation>> {
        let response = execute_legendary_handle_auth_json(
            self.config.legendary_command.clone(),
            ["eula", app_id, "--skip-epic", "--json"],
        )
        .await;
        if let Err(err) = response {
            log::warn!("Legendary eula error");
            log::debug!("Legendary eula output: {:?}", err);
            return Err(err);
        }
        let response: Vec<LegendaryEula> = response?;
        let eulas: Vec<AppEulaInformation> = response
            .into_iter()
            .map(|e| AppEulaInformation {
                id: e.key,
                name: e.title,
                version: e.version,
                url: e.url,
                body: e.body,
                country: "".to_string(),
                language: e.locale,
            })
            .collect();

        Ok(eulas)
    }

    pub async fn accept_eula(&self, app_id: &str) -> EmptyResult {
        execute_legendary_handle_auth_raw(
            self.config.legendary_command.clone(),
            ["eula", app_id, "--yes"],
        )
        .await?;
        Ok(())
    }

    pub async fn verify_auth(&self) -> EmptyResult {
        execute_legendary_handle_auth_secret(
            self.config.legendary_command.clone(),
            ["get-token", "--bearer"],
        )
        .await?;
        Ok(())
    }

    /// Uninstall an app
    pub async fn uninstall(&self, app_id: &str) -> EmptyResult {
        info!("Running legendary uninstall for app:{}", app_id);
        // Nothing of the download is worth waiting for
        DOWNLOAD.end(app_id, Duration::ZERO).await;
        execute_legendary_handle_auth_raw(
            self.config.legendary_command.clone(),
            ["uninstall", app_id, "--yes"],
        )
        .await?;
        Ok(())
    }

    /// Gets a summary of activated games on Ubisoft as long as the account is linked
    /// This allows us to run actual activation when it's necessary
    pub async fn uplay_link_status(&self) -> ResultWithError<LegendaryUplayStatus> {
        let (stdout, stderr) = execute_legendary_handle_auth_raw(
            self.config.legendary_command.clone(),
            ["activate", "--uplay", "--summary", "--json"],
        )
        .await?;

        if stderr.contains("No linked ubisoft account found!") {
            return Err("Ubisoft Connect account not linked with Epic Games".into());
        }
        let link_summary = serde_json::from_str(&stdout)?;
        Ok(link_summary)
    }

    /// Activates Ubisoft games on conntected Ubisoft account
    /// This lets Uplay start the game properly
    pub async fn uplay_activate(&self) -> EmptyResult {
        execute_legendary_handle_auth_raw(
            self.config.legendary_command.clone(),
            ["activate", "--uplay", "-y"],
        )
        .await?;
        Ok(())
    }
}

/// Follows a download and tells how it ended, unless it was stopped.
async fn report_download(
    game_info: &LegendaryGameInfo,
    rx: Receiver<OutputLine>,
    emitter: SignalEmitter<'_>,
    download: &Download,
) -> EmptyResult {
    let app_id = &game_info.game.app_name;
    let result = handle_download(game_info, rx, emitter.clone(), download).await;
    // The game may be downloading again by now, and this is not that download's result
    if download.is_stopped() {
        return Ok(());
    }

    if let Err(err) = result {
        log::error!("Download failed: {}", err);
        // Playserve tries again by itself when it was the network
        let reason = match err.downcast_ref::<PluginError>() {
            Some(err @ PluginError::NetworkRequired) => err.name().to_string(),
            _ => "Unexpected server response".to_owned(),
        };
        let _ = LibraryProviderSignals::install_failed(&emitter, app_id, &reason).await;

        return Err(PluginError::DownloadFailed.into());
    }
    let _ = LibraryProviderSignals::install_completed(&emitter, app_id.clone()).await;
    Ok(())
}

/// Handles the download thread when download is in progress
async fn handle_download(
    game_info: &LegendaryGameInfo,
    mut rx: Receiver<OutputLine>,
    emitter: SignalEmitter<'_>,
    download: &Download,
) -> EmptyResult {
    let app_id = game_info.game.app_name.clone();
    info!(
        "Starting new thread to read output from epic download app session for app:{}",
        app_id
    );

    let mut current_progress: f32 = -1.0;
    let mut no_internet_error_count: Option<Instant> = None;

    let mut current_verify_progress: f32 = 0.0;
    let mut current_verify_progress_with_large_file: f32 = 0.0;

    let mut disk_size = bytes_to_megabytes(game_info.get_disk_size());
    let mut total_size = bytes_to_megabytes(game_info.get_download_size());
    let mut remaining_size = total_size;

    // If we receive this warning in the logs 2 times without any progress, we should retry download
    let mut empty_queue_warning_count = 0;

    let mut has_finished = false;
    let mut is_game_installed = false;

    loop {
        // Each DLC tells that it has finished, and the game itself only after them
        let line = if has_finished {
            timeout(QUIET_AFTER_FINISH, rx.recv())
                .await
                .unwrap_or_default()
        } else {
            rx.recv().await
        };
        let line = match line {
            Some(OutputLine::Stdout(s) | OutputLine::Stderr(s)) => s,
            None => break,
        };

        log::debug!("Epicdownloader: {}", line);
        if download.is_stopped() {
            return Ok(());
        }

        if let Ok(size) = parse_size(&line, DownloadSizeType::Disk) {
            if size > disk_size {
                disk_size = size;
            }
        }
        if let Ok(size) = parse_size(&line, DownloadSizeType::Download) {
            remaining_size = size;
            if remaining_size > total_size {
                total_size = remaining_size;
            }
        }

        // Only trigger queue errors if we are downloading the game properly
        if line.contains("WARNING: Writer queue empty!") && no_internet_error_count.is_none() {
            empty_queue_warning_count += 1;

            if empty_queue_warning_count >= EPIC_MAX_WRITER_QUEUE_EMPTY_ERROR_COUNT {
                log::error!("Legendary not progressing download for app_id:{}", app_id);
                return Err(PluginError::NetworkRequired.into());
            }
        }

        if line.contains("No write access to") {
            return Err(line.into());
        }

        // Happens when verifying game files with repair functionality
        if let Some(captures) = VERIFICATION_PROGRESS_REGEX.captures(&line) {
            let Some(percentage) = captures.get(1).and_then(|x| x.as_str().parse::<f32>().ok())
            else {
                continue;
            };

            if percentage != current_verify_progress {
                current_verify_progress = percentage;
                log::info!(
                    "Legendary verification progress for app_id:{}, current: {:.1}%",
                    app_id,
                    current_verify_progress
                );
                LibraryProviderSignals::install_progressed(
                    &emitter,
                    app_id.clone(),
                    DownloadStage::Verifying,
                    0,
                    total_size as u64,
                    percentage.into(),
                )
                .await?;
            }

            continue;
        }

        // The above output stops and this starts when it starts verifying a large file, so we just add the current_progress to this percentage
        if let Some(captures) = VERIFYING_LARGE_FILE_REGEX.captures(&line) {
            let Some(percentage) = captures.get(1).and_then(|x| x.as_str().parse::<f32>().ok())
            else {
                continue;
            };
            let Some(file_size_mb) = captures.get(2) else {
                continue;
            };
            let file_size_bytes = megabytes_to_bytes(file_size_mb.as_str().parse().unwrap_or(0.0));
            let disk_size = 0; //Need to get the total disk size here
            let weight = if disk_size == 0 {
                0.0
            } else {
                file_size_bytes as f32 / disk_size as f32
            };

            let progress = current_verify_progress + (weight * percentage);
            if progress != current_verify_progress_with_large_file {
                current_verify_progress_with_large_file = progress;
                log::info!(
                    "Legendary verification progress for app_id:{}, current: {:.1}%",
                    app_id,
                    current_verify_progress_with_large_file
                );
                LibraryProviderSignals::install_progressed(
                    &emitter,
                    app_id.clone(),
                    DownloadStage::Verifying,
                    0,
                    total_size as u64,
                    current_verify_progress_with_large_file.into(),
                )
                .await?;
            }
            continue;
        }

        let capture = regex_capture(DOWNLOADED_SIZE_REGEX.to_owned(), line.clone());
        let capture = capture.split(' ').next_back().unwrap_or_default();
        let downloaded_size = capture.parse::<f32>();
        let capture = regex_capture(WRITTEN_SIZE_REGEX.to_owned(), line.clone());
        let capture = capture.split(' ').next_back().unwrap_or_default();
        let written_size = capture.parse::<f32>().map_or(0, megabytes_to_bytes);

        if let Ok(downloaded_size) = downloaded_size {
            no_internet_error_count = None;

            let mut progress =
                (((total_size - remaining_size) + downloaded_size) / total_size).min(1.0) * 100.0;
            progress = progress.clamp(0.0, 100.0);

            if progress != current_progress {
                empty_queue_warning_count = 0;
                current_progress = progress;

                log::info!("Verify {}: {}%", app_id, current_progress);
                LibraryProviderSignals::install_progressed(
                    &emitter,
                    app_id.clone(),
                    DownloadStage::Downloading,
                    written_size,
                    total_size as u64,
                    current_progress.into(),
                )
                .await?;
                continue;
            }
        }

        // Told once the game itself is installed. A DLC that fails after it does not take that back.
        if line.contains(DLCS_FOLLOW) {
            is_game_installed = true;
        }

        if SUCCESS_REGEX.is_match(&line) {
            log::info!("Finished downloading the app for app {}", app_id);
            has_finished = true;
            continue;
        }

        if NOT_AUTHED_ERROR_REGEX.is_match(&line) {
            log::error!("User not authorized when downloading app {}", app_id);
            return Err(PluginError::NotLoggedIn.into());
        }

        if NO_INTERNET_ERROR_REGEX.is_match(&line) {
            match no_internet_error_count {
                None => no_internet_error_count = Some(Instant::now()),
                Some(instant) => {
                    // Give it 10 seconds to reconnect to the network
                    // Also wait for legendary to potentially restart the workers
                    if instant.elapsed() > Duration::from_secs(10) {
                        log::error!("No internet when downloading app for app_id:{}", app_id);
                        return Err(PluginError::NetworkRequired.into());
                    }
                }
            }
        }
    }

    if !has_finished && !is_game_installed {
        return Err(PluginError::DownloadFailed.into());
    }
    LibraryProviderSignals::install_progressed(
        &emitter,
        app_id.clone(),
        DownloadStage::Downloading,
        total_size as u64,
        total_size as u64,
        100.0,
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod cloud_completion_tests {
    use super::*;
    use futures::StreamExt;
    use std::os::unix::fs::PermissionsExt;
    use tokio::io::{AsyncBufReadExt, BufReader};

    async fn run_fixture(stderr: &str, exit: u8, success: bool) {
        run_fixture_for_operation(stderr, exit, success, CloudSyncOperation::Upload).await;
    }

    async fn run_fixture_for_operation(
        stderr: &str,
        exit: u8,
        success: bool,
        operation: CloudSyncOperation,
    ) {
        let directory = std::env::temp_dir().join(format!(
            "egs-save-test-{}-{}",
            std::process::id(),
            rand::random::<u64>()
        ));
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join("bus.conf"),r#"<busconfig><type>session</type><listen>unix:tmpdir=/tmp</listen><policy context="default"><allow user="*"/><allow own="*"/><allow send_destination="*"/><allow receive_sender="*"/></policy></busconfig>"#).unwrap();
        let mut bus = Command::new("dbus-daemon")
            .args(["--nofork", "--print-address=1", "--nopidfile"])
            .arg(format!(
                "--config-file={}",
                directory.join("bus.conf").display()
            ))
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .expect("dbus-daemon required for protocol test");
        let address = BufReader::new(bus.stdout.take().unwrap())
            .lines()
            .next_line()
            .await
            .unwrap()
            .unwrap();
        let connection = zbus::connection::Builder::address(address.as_str())
            .unwrap()
            .build()
            .await
            .unwrap();
        let observer = zbus::connection::Builder::address(address.as_str())
            .unwrap()
            .build()
            .await
            .unwrap();
        let proxy = zbus::Proxy::new(
            &observer,
            connection.unique_name().unwrap().as_str(),
            "/fixture",
            "inc.kora.plugin.CloudSaveProvider",
        )
        .await
        .unwrap();
        let mut progress = proxy
            .receive_signal("CloudSaveSyncProgressed")
            .await
            .unwrap();
        let mut failures = proxy.receive_signal("CloudSaveSyncFailed").await.unwrap();
        let emitter = SignalEmitter::new(&connection, "/fixture").unwrap();
        let script = directory.join("legendary");
        // Fixtures are fixed test data; write their output through a separate file.
        std::fs::write(directory.join("stderr"), stderr).unwrap();
        std::fs::write(
            &script,
            format!(
                "#!/bin/sh\ncat '{}' >&2\nexit {exit}\n",
                directory.join("stderr").display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        let legendary = Legendary::new(Some(LegendaryConfig {
            legendary_command: script.to_string_lossy().into_owned(),
        }));
        let result = legendary
            .perform_cloud_sync(
                &emitter,
                "fixture-game",
                operation.clone(),
                &CloudPath {
                    alias: String::new(),
                    path: directory.to_string_lossy().into_owned(),
                    pattern: "*".into(),
                    recursive: true,
                    platforms: vec![],
                },
                false,
            )
            .await;
        if success {
            result.unwrap();
            let event = tokio::time::timeout(Duration::from_secs(1), progress.next())
                .await
                .unwrap()
                .unwrap();
            let (event,): (CloudSyncProgress,) = event.body().deserialize().unwrap();
            assert_eq!(event.app_id, "fixture-game");
            assert_eq!(event.progress, 100.0);
            assert_eq!(event.sync_state, operation);
            assert!(
                tokio::time::timeout(Duration::from_millis(10), failures.next())
                    .await
                    .is_err()
            );
        } else {
            assert!(result.is_err());
            let event = tokio::time::timeout(Duration::from_secs(1), failures.next())
                .await
                .unwrap()
                .unwrap();
            let (event,): (CloudSyncFailed,) = event.body().deserialize().unwrap();
            assert_eq!(event.app_id, "fixture-game");
            assert_eq!(event.sync_state, operation);
            assert!(
                tokio::time::timeout(Duration::from_millis(10), progress.next())
                    .await
                    .is_err()
            );
        }
        bus.kill().await.unwrap();
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test]
    async fn successful_command_emits_terminal_upload_signal() {
        run_fixture("Nothing to upload", 0, true).await;
    }
    #[tokio::test]
    async fn nonzero_exit_emits_failure_and_returns_error() {
        run_fixture("network unavailable", 23, false).await;
    }
    #[tokio::test]
    async fn zero_exit_conflict_is_failure_even_without_parseable_dates() {
        run_fixture("Save game is in conflict", 0, false).await;
    }
    #[tokio::test]
    async fn skipped_upload_is_not_misreported_as_success() {
        run_fixture("Save game downloading is disabled, skipping", 0, false).await;
    }
    #[tokio::test]
    async fn logged_error_with_zero_exit_does_not_emit_success() {
        run_fixture("[cli] ERROR: Upload failed", 0, false).await;
    }
    #[tokio::test]
    async fn explicit_download_emits_confirmed_download_completion() {
        run_fixture_for_operation("Nothing to download", 0, true, CloudSyncOperation::Download)
            .await;
    }
}

#[cfg(test)]
mod secret_output_tests {
    use super::*;
    use crate::utils::test_support::{capture_logs, fake_program, logged};

    // Prints fake secrets only for the calls that return them in real legendary.
    const FAKE_LEGENDARY: &str = r#"case "$1 $2" in
"get-token --bearer") echo 'fake-bearer-token-for-tests' ;;
"auth --code") echo 'fake-session-for-tests'; echo '[cli] INFO: Successfully logged in as "fake-user"' >&2 ;;
esac"#;

    fn legendary() -> (Legendary, PathBuf) {
        let program = fake_program("legendary", FAKE_LEGENDARY);
        let legendary = Legendary::new(Some(LegendaryConfig {
            legendary_command: program.to_string_lossy().into_owned(),
        }));
        (legendary, program)
    }

    #[tokio::test]
    async fn verify_auth_keeps_the_token_out_of_the_log() {
        capture_logs();
        let (legendary, program) = legendary();

        legendary.verify_auth().await.unwrap();

        let logs = logged();
        assert!(!logs.contains("fake-bearer-token-for-tests"), "{logs}");
        assert!(logs.contains("exited with exit status: 0"), "{logs}");
        std::fs::remove_dir_all(program.parent().unwrap()).unwrap();
    }

    #[tokio::test]
    async fn auth_keeps_the_session_out_of_the_log() {
        capture_logs();
        let (legendary, program) = legendary();

        legendary
            .auth(Some("fake-authorization-code".into()))
            .await
            .unwrap();

        let logs = logged();
        assert!(!logs.contains("fake-session-for-tests"), "{logs}");
        assert!(!logs.contains("fake-authorization-code"), "{logs}");
        assert!(
            logs.contains("Authorized legendary for username:fake-user"),
            "{logs}"
        );
        std::fs::remove_dir_all(program.parent().unwrap()).unwrap();
    }
}

#[cfg(test)]
#[path = "download_report_tests.rs"]
mod download_report_tests;
