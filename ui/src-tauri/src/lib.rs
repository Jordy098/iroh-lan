mod autostart;

use iroh_lan::manager::{NetworkManager, NetworkStatus};
use serde::Serialize;
use tauri::{
    AppHandle, Manager, State, WindowEvent,
    menu::{Menu, MenuItem},
    tray::{MouseButton, MouseButtonState, TrayIconBuilder, TrayIconEvent},
};

const MAIN_WINDOW: &str = "main";

/// Without a tray icon there would be no way back to a hidden window.
struct TrayAvailable(bool);

fn err(e: anyhow::Error) -> String {
    format!("{e:#}")
}

#[tauri::command]
async fn list_networks(manager: State<'_, NetworkManager>) -> Result<Vec<NetworkStatus>, String> {
    Ok(manager.list())
}

#[tauri::command]
async fn add_network(
    manager: State<'_, NetworkManager>,
    name: String,
    password: String,
) -> Result<String, String> {
    manager.add(&name, &password).await.map_err(err)
}

#[tauri::command]
async fn connect_network(manager: State<'_, NetworkManager>, id: String) -> Result<(), String> {
    manager.connect(&id).await.map_err(err)
}

#[tauri::command]
async fn disconnect_network(manager: State<'_, NetworkManager>, id: String) -> Result<(), String> {
    manager.disconnect(&id).await.map_err(err)
}

#[tauri::command]
async fn remove_network(manager: State<'_, NetworkManager>, id: String) -> Result<(), String> {
    manager.remove(&id).await.map_err(err)
}

#[tauri::command]
async fn network_password(
    manager: State<'_, NetworkManager>,
    id: String,
) -> Result<String, String> {
    manager.password(&id).map_err(err)
}

#[derive(Debug, Serialize)]
struct AutostartStatus {
    supported: bool,
    enabled: bool,
}

#[tauri::command]
async fn get_autostart() -> Result<AutostartStatus, String> {
    Ok(AutostartStatus {
        supported: autostart::SUPPORTED,
        enabled: autostart::is_enabled().map_err(err)?,
    })
}

#[tauri::command]
async fn set_autostart(enabled: bool) -> Result<(), String> {
    if enabled {
        autostart::enable().map_err(err)
    } else {
        autostart::disable().map_err(err)
    }
}

fn show_window(app: &AppHandle) {
    if let Some(window) = app.get_webview_window(MAIN_WINDOW) {
        let _ = window.show();
        let _ = window.unminimize();
        let _ = window.set_focus();
    }
}

/// Leaves all networks properly, then exits. They stay enabled for next time.
fn quit(app: &AppHandle) {
    let app = app.clone();
    tauri::async_runtime::spawn(async move {
        if let Some(window) = app.get_webview_window(MAIN_WINDOW) {
            let _ = window.hide();
        }
        app.state::<NetworkManager>().shutdown().await;
        app.exit(0);
    });
}

fn create_tray(app: &AppHandle) -> tauri::Result<()> {
    let open = MenuItem::with_id(app, "open", "Open iroh-lan", true, None::<&str>)?;
    let quit_item = MenuItem::with_id(app, "quit", "Quit", true, None::<&str>)?;
    let menu = Menu::with_items(app, &[&open, &quit_item])?;

    let mut tray = TrayIconBuilder::new()
        .tooltip("iroh-lan")
        .menu(&menu)
        .show_menu_on_left_click(false)
        .on_menu_event(|app, event| match event.id.as_ref() {
            "open" => show_window(app),
            "quit" => quit(app),
            _ => {}
        })
        .on_tray_icon_event(|tray, event| {
            if let TrayIconEvent::Click {
                button: MouseButton::Left,
                button_state: MouseButtonState::Up,
                ..
            } = event
            {
                show_window(tray.app_handle());
            }
        });
    if let Some(icon) = app.default_window_icon() {
        tray = tray.icon(icon.clone());
    }
    tray.build(app)?;
    Ok(())
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    #[cfg(debug_assertions)]
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_thread_ids(true)
        .init();

    tauri::Builder::default()
        // Has to be the first plugin. Two instances would join the same networks
        // with the same identity.
        .plugin(tauri_plugin_single_instance::init(|app, args, _cwd| {
            if !args.iter().any(|a| a == autostart::AUTOSTART_ARG) {
                show_window(app);
            }
        }))
        .plugin(tauri_plugin_opener::init())
        .setup(|app| {
            let store = app.path().app_data_dir()?.join("networks.json");
            let manager = NetworkManager::load(store)?;
            app.manage(manager.clone());
            tauri::async_runtime::spawn(async move { manager.start_enabled().await });

            let tray = create_tray(app.handle());
            if let Err(e) = &tray {
                tracing::warn!("no tray icon available: {e}");
            }
            app.manage(TrayAvailable(tray.is_ok()));

            if !(autostart::started_automatically() && tray.is_ok()) {
                show_window(app.handle());
            }

            // The executable may have been moved since autostart was enabled
            #[cfg(not(debug_assertions))]
            std::thread::spawn(|| {
                if let Ok(true) = autostart::is_enabled() {
                    let _ = autostart::enable();
                }
            });
            Ok(())
        })
        .on_window_event(|window, event| {
            if let WindowEvent::CloseRequested { api, .. } = event {
                api.prevent_close();
                let app = window.app_handle();
                if app.state::<TrayAvailable>().0 {
                    let _ = window.hide();
                } else {
                    quit(app);
                }
            }
        })
        .invoke_handler(tauri::generate_handler![
            list_networks,
            add_network,
            connect_network,
            disconnect_network,
            remove_network,
            network_password,
            get_autostart,
            set_autostart,
        ])
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}
