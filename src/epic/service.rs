use crate::auth::user::User;
use crate::constants::LIBRARY_PROVIDER_ID;
use crate::epic::models::LegendaryUserConfig;
use crate::epic::overlay;
use crate::epic::{
    common::require_legendary,
    config::LegendaryConfig,
    legendary::Legendary,
    models::{LegendaryGameListInfo, LegendaryInstalledGameResponse},
};

use crate::plugin::errors::PluginError;
use crate::plugin::library_provider::LibraryProviderSignals;
use crate::types::app::{
    AppEulaInformation, AppType, InstallOption, InstallScript, InstalledApp, ItemMetadata,
    LaunchOption, PlaytronAppType, PlaytronImage, PlaytronProvider, ProviderItem, Registry,
    RegistryEntry, RequirementOSConfig, RunProcessParams,
};
use crate::types::cloud_sync::{CloudPath, CloudSyncOperation};
use crate::types::results::{EmptyResult, ResultWithError};
use crate::utils::child::command_sync;
use crate::utils::move_game::{
    check_destination, copy_folder_with_progress, discard_copy, handle_leftovers, is_same_folder,
    put_in_place, remove_replaced, set_aside, undo_put_in_place,
};
use crate::utils::save_paths;
use futures::StreamExt;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use zbus::fdo;
use zbus::object_server::SignalEmitter;

use super::common::{read_local_game_info, read_metadata_from_cache};

lazy_static::lazy_static! {
    static ref MOVE_CANCELLATION_TOKEN: Mutex<Option<CancellationToken>> = Mutex::default();
}

#[derive(Default)]
pub struct UserData {
    pub user_id: Option<String>,
    pub account: Option<String>,
}

fn legendary_app_to_provider_item(legendary_app: &LegendaryGameListInfo) -> ProviderItem {
    ProviderItem {
        id: legendary_app.app_name.clone(),
        name: legendary_app.app_title.to_string(),
        provider: LIBRARY_PROVIDER_ID.to_string(),
        app_type: AppType::Game,
        release_state: crate::types::app::ReleaseState::Released,
        release_date: 0,
    }
}

/// Whether another game is installed in `folder`. An add-on has the folder of its game.
fn is_used_by_another(
    games: &[LegendaryInstalledGameResponse],
    app_id: &str,
    folder: &Path,
) -> bool {
    games.iter().any(|game| {
        game.app_name != app_id && !game.is_dlc && Path::new(&game.install_path) == folder
    })
}

/// Where a folder of a move says which game it has, in the format of the files for Epic's launcher.
/// Without it a folder that is left after a power cut could not be told from the person's own.
const MARK: &str = ".egstore/playtron-move.mancpn";

async fn mark(folder: &Path, app_id: &str) {
    let marked = async {
        tokio::fs::create_dir_all(folder.join(".egstore")).await?;
        let mark = serde_json::json!({ "AppName": app_id }).to_string();
        tokio::fs::write(folder.join(MARK), mark).await
    };
    if let Err(err) = marked.await {
        log::warn!("Could not mark {folder:?} for the move: {err}");
    }
}

async fn remove_mark(folder: &Path) {
    if tokio::fs::remove_file(folder.join(MARK)).await.is_ok() {
        // Stays if it has other files
        tokio::fs::remove_dir(folder.join(".egstore")).await.ok();
    }
}

/// Fails if another game is installed in the new folder of a move, or if it can be the person's own.
/// Only the files for Epic's launcher tell which game a folder has.
async fn check_new_folder(
    games: &[LegendaryInstalledGameResponse],
    app_id: &str,
    from: &Path,
    to: &Path,
) -> EmptyResult {
    if is_used_by_another(games, app_id, to) {
        return Err(format!("Another game is installed in {to:?}").into());
    }
    let is_this_game = std::fs::read_dir(to.join(".egstore")).is_ok_and(|files| {
        files.flatten().map(|file| file.path()).any(|path| {
            path.extension()
                .is_some_and(|extension| extension == "mancpn")
                && std::fs::read(path)
                    .ok()
                    .and_then(|data| serde_json::from_slice::<serde_json::Value>(&data).ok())
                    .is_some_and(|data| data["AppName"] == app_id)
        })
    });
    Ok(check_destination(from, to, is_this_game).await?)
}

#[derive(Clone)]
pub struct EpicService {
    config: LegendaryConfig,
    legendary: Legendary,
    pub user_data: Arc<Mutex<UserData>>,
}

impl EpicService {
    pub fn new() -> Self {
        let config = LegendaryConfig::new();
        Self {
            config: config.clone(),
            legendary: Legendary::new(Some(config)),
            user_data: Arc::default(),
        }
    }

    pub async fn auth(&self, authorization_code: Option<String>) -> fdo::Result<()> {
        let account = self.legendary.auth(authorization_code).await;
        if account.is_err() {
            return Err(fdo::Error::Failed("Failed to authenticate".to_string()));
        }

        self.set_account().await;
        Ok(())
    }

    pub async fn initialize(&self) -> Result<(), String> {
        let result: Result<(), String> = require_legendary(&self.config.legendary_command)
            .await
            .map_err(|e| e.to_string());
        result
    }

    pub async fn get_user_json(&self) -> ResultWithError<LegendaryUserConfig> {
        let config_home = std::env::var("XDG_CONFIG_HOME")
            .or_else(|_err| std::env::var("HOME").map(|var| format!("{var}/.config")))?;
        let dir: PathBuf = config_home.into();
        let user_location = dir.join("legendary/user.json");
        let data = tokio::fs::read_to_string(user_location).await?;
        let config = serde_json::from_str::<LegendaryUserConfig>(&data)?;
        Ok(config)
    }

    async fn is_correct_auth(&self) -> bool {
        if let Err(err) = self.legendary.verify_auth().await {
            if err
                .downcast::<PluginError>()
                .is_ok_and(|err| !matches!(*err, PluginError::NetworkRequired))
            {
                return false;
            }
        }

        true
    }

    pub async fn set_account(&self) -> bool {
        match self.get_user_json().await {
            Ok(data) => {
                let mut lock = self.user_data.lock();
                lock.user_id = Some(data.account_id);
                lock.account = Some(data.display_name);
            }
            Err(err) => {
                log::error!("Failed to load user data {err}");
                let mut lock = self.user_data.lock();
                lock.user_id = None;
                lock.account = None;
            }
        }
        if !self.is_correct_auth().await {
            let mut lock = self.user_data.lock();
            lock.user_id = None;
            lock.account = None;
            return false;
        }
        tokio::spawn(async {
            if let Err(err) = User::emit_new_user_state_update().await {
                log::error!("Failed to update user account data {err:?}");
            }
        });
        true
    }

    pub async fn logout(&self) -> EmptyResult {
        match self.legendary.logout().await {
            Ok(_) => {
                self.set_account().await;
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    pub async fn get_download_size(&self, app_id: &str) -> ResultWithError<u64> {
        let game_info = self.legendary.info(app_id, false).await?;
        Ok(game_info.get_download_size())
    }

    pub async fn get_installed_apps(
        &self,
        emitter: SignalEmitter<'_>,
    ) -> fdo::Result<Vec<InstalledApp>> {
        match self.legendary.get_installed_apps().await {
            Ok(legendary_installed) => {
                let installed_apps = legendary_installed
                    .iter()
                    .map(|installed_app| InstalledApp {
                        app_id: installed_app.app_name.clone(),
                        installed_path: installed_app.install_path.clone(),
                        downloaded_bytes: installed_app.install_size,
                        total_download_size: installed_app.install_size,
                        disk_size: installed_app.install_size,
                        version: installed_app.version.clone(),
                        latest_version: installed_app.version.clone(),
                        update_pending: installed_app.needs_verification,
                        os: installed_app.platform.clone(),
                        language: "".to_owned(),
                        disabled_dlc: vec![],
                    })
                    .collect();

                if let Ok(updated) = self
                    .legendary
                    .get_installed_apps_versions(&legendary_installed)
                    .await
                {
                    for (app_id, version) in updated {
                        if let Err(err) = emitter.app_new_version_found(app_id, version).await {
                            log::error!("Failed to notify about new version for {err}");
                        }
                    }
                }

                Ok(installed_apps)
            }
            Err(e) => Err(fdo::Error::Failed(e.to_string())),
        }
    }

    pub async fn get_provider_item(&self, app_id: &str) -> fdo::Result<ProviderItem> {
        match self.legendary.info(app_id, false).await {
            Ok(app_info) => {
                let item = ProviderItem {
                    id: app_info.game.app_name.clone(),
                    name: app_info.game.title.to_string(),
                    provider: LIBRARY_PROVIDER_ID.to_string(),
                    app_type: AppType::Game,
                    release_state: crate::types::app::ReleaseState::Released,
                    release_date: 0,
                };
                Ok(item)
            }
            Err(e) => Err(fdo::Error::Failed(e.to_string())),
        }
    }
    pub async fn get_provider_items(&self) -> fdo::Result<Vec<ProviderItem>> {
        let apps = match self.legendary.get_apps().await {
            Ok(apps) => apps,
            Err(e) => {
                return Err(fdo::Error::Failed(e.to_string()));
            }
        };
        let items: Vec<ProviderItem> = apps.iter().map(legendary_app_to_provider_item).collect();
        Ok(items)
    }

    pub async fn uninstall(&self, app_id: &str) -> fdo::Result<()> {
        match self.legendary.uninstall(app_id).await {
            Ok(_) => Ok(()),
            Err(e) => Err(fdo::Error::Failed(e.to_string())),
        }
    }

    pub async fn get_install_options(
        &self,
        app_id: &str,
    ) -> ResultWithError<Vec<(String, String, Vec<String>)>> {
        let metadata = read_metadata_from_cache(app_id).await?;

        let branches: Vec<String> = metadata
            .namespaces
            .into_values()
            .map(|n| n.sandbox_name)
            .collect();
        let game_info = self.legendary.info(app_id, false).await?;
        let languages = game_info.get_languages();

        Ok(vec![
            (
                "branch".to_string(),
                "Branch to install from".to_string(),
                branches,
            ),
            (
                "languages".to_string(),
                "Supported languages".to_string(),
                languages,
            ),
        ])
    }

    pub async fn install(
        &self,
        app_id: &str,
        base_path: String,
        options: HashMap<String, zbus::zvariant::Value<'_>>,
        emitter: SignalEmitter<'_>,
    ) -> fdo::Result<u32> {
        let verify = match options.get("verify") {
            Some(v) => v.clone().downcast::<bool>().ok(),
            None => Some(false),
        };

        let install_options = InstallOption {
            language: options
                .get("language")
                .and_then(|l| l.clone().downcast::<String>().ok()),
            os: options
                .get("os")
                .and_then(|os| os.clone().downcast::<String>().ok()),
            branch: options
                .get("branch")
                .and_then(|b| b.clone().downcast::<String>().ok()),
            verify,
        };

        match self
            .legendary
            .install(
                app_id.to_string(),
                base_path,
                install_options,
                emitter.clone(),
            )
            .await
        {
            Ok(_) => Ok(1),
            Err(e) => Err(fdo::Error::Failed(e.to_string())),
        }
    }

    pub async fn pause_install(&self) -> fdo::Result<()> {
        match self.legendary.pause_download().await {
            Ok(_) => Ok(()),
            Err(e) => Err(fdo::Error::Failed(e.to_string())),
        }
    }

    pub async fn get_launch_options(
        &self,
        app_id: &str,
        params: HashMap<String, zbus::zvariant::Value<'_>>,
    ) -> fdo::Result<Vec<LaunchOption>> {
        match self
            .legendary
            .get_launch_options(app_id.to_string(), params)
            .await
        {
            Ok(launch_options) => Ok(launch_options),
            Err(e) => Err(fdo::Error::Failed(e.to_string())),
        }
    }

    pub async fn get_post_install_steps(&self, app_id: String) -> fdo::Result<String> {
        let post_install_steps = self.legendary.get_prerequisites(&app_id).await;
        match post_install_steps {
            Ok(Some(post_install_steps)) => {
                let install_script: InstallScript = InstallScript {
                    path: post_install_steps.get_prerequisite_id(),
                    registry: Registry {
                        dword: None,
                        string: Some(vec![RegistryEntry {
                            group: "HKEY_CLASSES_ROOT\\com.epicgames.launcher".to_string(),
                            key: "(Default)".to_string(),
                            value: "".to_string(),
                            language: None,
                        }]),
                    },
                    run_process: [RunProcessParams {
                        name: post_install_steps.get_prerequisite_id(),
                        has_run_key: None,
                        process: post_install_steps.path,
                        command: Some(post_install_steps.args),
                        no_clean_up: None,
                        minimum_has_run_value: None,
                        requirement_os: RequirementOSConfig {
                            is_64_bit_windows: None,
                            os_type: None,
                        },
                    }]
                    .to_vec(),
                };
                Ok(
                    serde_json::to_string::<Vec<InstallScript>>(&[install_script].to_vec())
                        .unwrap(),
                )
            }
            Ok(None) => Ok("[]".to_string()),
            Err(e) => Err(fdo::Error::Failed(e.to_string())),
        }
    }

    pub async fn import(&self, app_id: &str, install_folder: &str) -> fdo::Result<()> {
        match self.legendary.import(app_id, install_folder).await {
            Ok(_) => Ok(()),
            Err(e) => Err(fdo::Error::Failed(e.to_string())),
        }
    }

    pub async fn move_item(
        &self,
        app_id: String,
        base_path: String,
        emitter: &SignalEmitter<'_>,
    ) -> ResultWithError<String> {
        let cancellation = CancellationToken::new();
        {
            let mut lock = MOVE_CANCELLATION_TOKEN.lock();
            if lock.is_some() {
                return Err(PluginError::DownloadInProgress.into());
            }
            *lock = Some(cancellation.clone())
        }

        let moved = self
            .move_game(&app_id, &base_path, cancellation, emitter)
            .await;
        *MOVE_CANCELLATION_TOKEN.lock() = None;
        moved
    }

    async fn move_game(
        &self,
        app_id: &str,
        base_path: &str,
        cancellation: CancellationToken,
        emitter: &SignalEmitter<'_>,
    ) -> ResultWithError<String> {
        let games = self.legendary.get_recorded_apps().await?;
        let game_info = games.iter().find(|game| game.app_name == app_id);
        let game_info = game_info.ok_or("Game not installed")?;

        let from = Path::new(&game_info.install_path);
        let folder_name = from.file_name().ok_or("Game has no install folder")?;
        let to = Path::new(base_path).join(folder_name);
        let install_folder = to.to_string_lossy().into_owned();
        log::info!("Moving from {from:?} to {to:?}");
        if is_same_folder(from, &to).await {
            return Ok(install_folder);
        }
        handle_leftovers(&to).await;
        check_new_folder(&games, app_id, from, &to).await?;

        mark(from, app_id).await;
        let moved = self
            .copy_and_switch(app_id, from, &to, cancellation, emitter)
            .await;
        // Only a crash leaves the mark. A folder that stays under another name can keep it
        remove_mark(if moved.is_ok() { &to } else { from }).await;
        moved?;
        Ok(install_folder)
    }

    async fn copy_and_switch(
        &self,
        app_id: &str,
        from: &Path,
        to: &Path,
        cancellation: CancellationToken,
        emitter: &SignalEmitter<'_>,
    ) -> EmptyResult {
        let base_path = to.parent().and_then(Path::to_str).ok_or("Invalid folder")?;
        // legendary move doesn't support moving to a different drive
        let mut progress = copy_folder_with_progress(from, to, cancellation);
        while let Some(progress) = progress.next().await {
            emitter
                .move_item_progressed(app_id.to_owned(), progress?.into())
                .await
                .ok();
        }

        // One can have been installed there meanwhile
        let games = match self.legendary.get_recorded_apps().await {
            Ok(games) => games,
            Err(err) => {
                discard_copy(to).await;
                return Err(err);
            }
        };
        if let Err(err) = check_new_folder(&games, app_id, from, to).await {
            discard_copy(to).await;
            return Err(err);
        }
        let replaced = put_in_place(to).await?;
        // Legendary doesn't always say when it fails, so ask it which folder it uses now
        let recorded = self.legendary.move_app_to_drive(app_id, base_path).await;
        let recorded_apps = match self.legendary.get_recorded_apps().await {
            Ok(apps) => apps,
            Err(err) => {
                log::error!("Keeping {from:?} and {replaced:?}, could not ask Legendary: {err}");
                recorded?;
                return Ok(());
            }
        };
        let game_info = recorded_apps.iter().find(|game| game.app_name == app_id);
        let used = game_info.map(|game_info| PathBuf::from(&game_info.install_path));
        if used.as_deref() != Some(to) {
            if used.as_deref() == Some(from) {
                undo_put_in_place(to, replaced).await;
            } else {
                log::error!("Keeping {from:?} and {to:?}, Legendary uses {used:?}");
            }
            recorded?;
            return Err("Legendary did not record the new folder".into());
        }

        if is_used_by_another(&games, app_id, from) {
            log::warn!("Keeping {from:?}, another game is installed in it");
            return Ok(());
        }
        // Legendary's record of the new folder has to be stored before the old one goes
        command_sync().await;
        let old = set_aside(from, "old").await.unwrap_or_else(|err| {
            log::error!("Could not rename {from:?}: {err}");
            from.to_owned()
        });
        remove_replaced(&old, replaced, to).await;

        Ok(())
    }

    pub async fn cancel_move(&self, _app_id: &str) {
        let lock = MOVE_CANCELLATION_TOKEN.lock();
        if let Some(token) = lock.as_ref() {
            token.cancel()
        }
    }

    pub async fn cloud_save_download(
        &self,
        emitter: &SignalEmitter<'_>,
        app_id: &str,
        paths: Vec<CloudPath>,
        force: bool,
    ) -> fdo::Result<()> {
        let path = paths
            .first()
            .ok_or(fdo::Error::Failed("No path specified".to_string()))?;
        match self
            .legendary
            .perform_cloud_sync(emitter, app_id, CloudSyncOperation::Download, path, force)
            .await
        {
            Ok(_) => Ok(()),
            Err(e) => Err(fdo::Error::Failed(e.to_string())),
        }
    }

    pub async fn cloud_save_upload(
        &self,
        emitter: &SignalEmitter<'_>,
        app_id: &str,
        paths: Vec<CloudPath>,
        force: bool,
    ) -> fdo::Result<()> {
        let path = paths
            .first()
            .ok_or(fdo::Error::Failed("No path specified".to_string()))?;
        match self
            .legendary
            .perform_cloud_sync(emitter, app_id, CloudSyncOperation::Upload, path, force)
            .await
        {
            Ok(_) => Ok(()),
            Err(e) => Err(fdo::Error::Failed(e.to_string())),
        }
    }

    pub async fn get_eulas(&self, app_id: &str) -> ResultWithError<Vec<AppEulaInformation>> {
        self.legendary.get_eulas(app_id).await
    }

    pub async fn accept_eula(&self, app_id: &str) -> EmptyResult {
        self.legendary.accept_eula(app_id).await
    }

    pub async fn get_save_path_patterns(
        &self,
        app_id: String,
        platform: String,
    ) -> fdo::Result<Vec<CloudPath>> {
        // The save folders are in the metadata legendary caches, which is read directly: asking
        // legendary costs seconds before every launch. It is asked only when nothing is cached.
        let (folder, folder_mac) = match read_local_game_info(&app_id).await {
            Ok(info) => (info.cloud_save_folder, info.cloud_save_folder_mac),
            Err(_) => {
                let game_info = self
                    .legendary
                    .info(&app_id, false)
                    .await
                    .map_err(|e| fdo::Error::Failed(e.to_string()))?;
                (
                    game_info.game.cloud_save_folder,
                    game_info.game.cloud_save_folder_mac,
                )
            }
        };
        let path = if platform == "mac" {
            folder_mac.or(folder)
        } else {
            folder
        }
        .unwrap_or_default();
        let mut paths = Vec::new();
        let user_id = self.user_data.lock().user_id.clone();
        if !path.is_empty() {
            paths.push(CloudPath {
                alias: "__default".to_string(),
                pattern: "*".to_string(),
                recursive: true,
                platforms: [platform].to_vec(),
                path: save_paths::expand_path_variables(path, user_id.unwrap_or_default()),
            });
        }
        Ok(paths)
    }

    pub async fn pre_launch_hook(
        &self,
        app_id: &str,
        using_offline_mode: bool,
    ) -> ResultWithError<Vec<String>> {
        log::info!(
            "Pre launch hook for {} (offline mode: {})",
            app_id,
            using_offline_mode
        );

        // Only the install path is needed, which is in legendary's installed.json.
        let install_path = match read_local_game_info(app_id)
            .await
            .ok()
            .and_then(|info| info.install_path)
        {
            Some(install_path) => install_path,
            None => {
                self.legendary
                    .info(app_id, true)
                    .await?
                    .install
                    .ok_or(format!("Install info not found for {}", app_id))?
                    .install_path
            }
        };
        let prefix_path = PathBuf::from(install_path)
            .parent()
            .and_then(|p| p.parent())
            .and_then(|p| p.parent())
            .map(|p| p.join("wine_prefixes").join("epicgames").join(app_id));
        if let Some(prefix_path) = prefix_path {
            overlay::set_for_prefix(
                &self.config.clone(),
                &prefix_path,
                overlay::ENABLED_FOR_GAMES,
            )
            .await?;
        }

        let game_meta: LegendaryGameListInfo = read_metadata_from_cache(app_id).await?;
        if game_meta
            .get_partner_link_type()
            .is_some_and(|link| link == "ubisoft")
        {
            let status = self.legendary.uplay_link_status().await?;
            let is_game_redeemable = status.redeemable.iter().any(|game| game.app_name == app_id);
            if is_game_redeemable {
                if let Err(err) = self.legendary.uplay_activate().await {
                    log::error!("Failed to activate game on ubisoft {err:?}");
                }
            }
        }
        Ok(Vec::new())
    }

    pub async fn get_item_metadata(&self, app_id: &str) -> ResultWithError<String> {
        let game_meta: LegendaryGameListInfo = read_metadata_from_cache(app_id).await?;
        let namespace = game_meta.metadata.namespace.to_owned();
        let images: Vec<PlaytronImage> = game_meta.get_images();
        let app_type: Option<PlaytronAppType> = game_meta.get_app_type();

        let item_meta = ItemMetadata {
            id: app_id.to_owned(),
            name: game_meta.app_title.to_owned(),
            slug: app_id.to_owned(),
            app_type: app_type.ok_or("App type not found")?,
            providers: vec![PlaytronProvider {
                namespace,
                provider: LIBRARY_PROVIDER_ID.to_string(),
                provider_app_id: app_id.to_owned(),
                store_id: game_meta.metadata.id.to_owned(),
                product_store_link: "https://store.epicgames.com".to_owned(),
                parent_store_id: None,
                last_imported_timestamp: None,
                known_dlc_store_ids: vec![],
            }],
            developers: vec![game_meta.metadata.developer.to_owned()],
            publishers: vec![],
            description: "".to_string(),
            summary: "".to_string(),
            tags: vec![],
            images,
        };
        Ok(serde_json::to_string(&item_meta)?)
    }
}

#[cfg(test)]
#[path = "move_item_tests.rs"]
mod move_item_tests;
