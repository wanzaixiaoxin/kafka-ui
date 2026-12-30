#![windows_subsystem = "windows"]

mod app;
mod datatable;
mod feedback;
mod i18n;
mod licenses;
mod pages;
mod updater;
mod ui_helpers;

use std::sync::Arc;

use ely_core::theme::{Mode, Theme};
use gpui::{App, AppContext, Bounds, TitlebarOptions, WindowBounds, WindowOptions, px, size};
use kafka_core::logging::init_tracing_with_file;
use kafka_core::service::KafkaCore;
use kafka_core::default_data_dir;

use app::KafkaApp;

fn main() {
    let data_dir = default_data_dir();
    let _ = std::fs::create_dir_all(&data_dir);
    let panic_dir = data_dir.clone();
    std::panic::set_hook(Box::new(move |info| {
        let msg = format!("PANIC: {info}\n{}", std::backtrace::Backtrace::force_capture());
        let _ = std::fs::write(panic_dir.join("panic.log"), &msg);
    }));

    let (log_service, events_tx) = init_tracing_with_file(&data_dir);
    tracing::info!("Kafka Client (GPUI native) starting");

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("failed to build tokio runtime");
    let rt = Arc::new(rt);

    let core = Arc::new(KafkaCore::new(data_dir.clone(), log_service, events_tx.clone()));
    let initial_theme = core.store.blocking_read().get_settings().theme;

    gpui_platform::application()
        .with_assets(ely_core::Assets)
        .run(move |cx: &mut App| {
            if let Err(e) = ely_core::init(cx) {
                tracing::error!("Ely init failed: {e}");
                return;
            }

            let mode = match initial_theme.as_str() {
                "dark" => Mode::Dark,
                _ => Mode::Light,
            };
            Theme::set_mode_now(mode, cx);

            // Fit common displays (1366x768 laptops and scaled 1080p screens):
            // 88% of the primary display's usable work area (excludes taskbar), capped at 1240x760.
            let work_size = cx
                .primary_display()
                .map(|d| d.visible_bounds().size)
                .unwrap_or_else(|| size(px(1366.0), px(768.0)));
            let win_w = (work_size.width * 0.88).min(px(1240.0));
            let win_h = (work_size.height * 0.88).min(px(760.0));
            let bounds = Bounds::centered(None, size(win_w, win_h), cx);

            let options = WindowOptions {
                window_bounds: Some(WindowBounds::Windowed(bounds)),
                titlebar: Some(TitlebarOptions {
                    title: Some("Kafka Client".into()),
                    appears_transparent: false,
                    traffic_light_position: None,
                }),
                window_min_size: Some(size(px(960.0), px(600.0))),
                inactive_frame_interval: None,
                ..Default::default()
            };

            let rt_for_window = rt.clone();
            let core_for_window = core.clone();
            let opening = cx.open_window(options, move |window, cx| {
                cx.new(|cx| KafkaApp::new(rt_for_window.clone(), core_for_window.clone(), None, window, cx))
            });

            cx.spawn(async move |cx| {
                match opening.await {
                    Ok(_) => {
                        cx.update(|cx| cx.activate(true));
                    }
                    Err(e) => {
                        tracing::error!("Failed to open window: {e}");
                    }
                }
            })
            .detach();
        });
}
