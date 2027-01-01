#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]
mod app;
use eframe::egui;
fn main() -> eframe::Result {
    if std::env::args().any(|a| a == "--help" || a == "-h") {
        println!(
            "Telemetry Lab {}\n\nCapture, build and replay industrial telemetry scenarios.\n\nTELEMETRY_LAB_DB  Override the local SQLite database.\nRUNBOARD_DIR     Override the Runboard trace directory.",
            env!("CARGO_PKG_VERSION")
        );
        return Ok(());
    }
    let icon = eframe::icon_data::from_png_bytes(include_bytes!("../assets/icon-256.png"))
        .expect("valid embedded icon");
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_title("Telemetry Lab")
            .with_icon(icon)
            .with_inner_size([1320.0, 900.0])
            .with_min_inner_size([1000.0, 700.0]),
        ..Default::default()
    };
    eframe::run_native(
        "Telemetry Lab",
        options,
        Box::new(|cc| {
            industrial_egui_theme::apply(&cc.egui_ctx);
            Ok(Box::new(app::Lab::open()))
        }),
    )
}
