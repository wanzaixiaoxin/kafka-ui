use chrono::{Local, NaiveDate, NaiveDateTime, TimeZone};
use ely_core::data_display::{Badge, Tone};
use ely_core::theme::ActiveTheme;
use gpui::{App, Div, ElementId, InteractiveElement, StatefulInteractiveElement, FontWeight, IntoElement, ParentElement, Styled, div, px};

pub fn fmt_ts(ms: i64) -> String {
    if ms <= 0 {
        return "-".to_string();
    }
    Local
        .timestamp_millis_opt(ms)
        .single()
        .map(|dt| dt.format("%Y-%m-%d %H:%M:%S").to_string())
        .unwrap_or_else(|| "-".to_string())
}

pub fn parse_timestamp_ms(text: &str) -> Option<i64> {
    let t = text.trim();
    if t.is_empty() {
        return None;
    }
    if let Ok(n) = t.parse::<i64>() {
        return Some(n);
    }
    for fmt in ["%Y-%m-%d %H:%M:%S", "%Y/%m/%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"] {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(t, fmt) {
            if let Some(dt) = Local.from_local_datetime(&ndt).single() {
                return Some(dt.timestamp_millis());
            }
        }
    }
    if let Ok(nd) = NaiveDate::parse_from_str(t, "%Y-%m-%d") {
        if let Some(ndt) = nd.and_hms_opt(0, 0, 0) {
            if let Some(dt) = Local.from_local_datetime(&ndt).single() {
                return Some(dt.timestamp_millis());
            }
        }
    }
    None
}

pub fn short_text(s: &str, max_chars: usize) -> String {
    let clean = s.replace('\n', " ").replace('\r', "");
    let count = clean.chars().count();
    if count <= max_chars {
        clean
    } else {
        let head: String = clean.chars().take(max_chars).collect();
        format!("{head}…")
    }
}

pub fn pretty_json(text: &str) -> String {
    if let Ok(val) = serde_json::from_str::<serde_json::Value>(text) {
        return serde_json::to_string_pretty(&val).unwrap_or_else(|_| text.to_string());
    }
    text.to_string()
}

pub fn kv_lines(text: &str) -> Vec<(String, String)> {
    text.lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .filter_map(|line| {
            let (k, v) = line.split_once('=')?;
            let k = k.trim();
            if k.is_empty() { None } else { Some((k.to_string(), v.trim().to_string())) }
        })
        .collect()
}

pub fn lag_tone(lag: &str) -> Tone {
    match lag.parse::<i64>().unwrap_or(0) {
        n if n <= 0 => Tone::Success,
        n if n < 100 => Tone::Info,
        n if n < 1000 => Tone::Warning,
        _ => Tone::Danger,
    }
}

pub fn group_state_tone(state: &str) -> Tone {
    match state {
        "Stable" => Tone::Success,
        "PreparingRebalance" | "CompletingRebalance" => Tone::Warning,
        "Dead" => Tone::Danger,
        _ => Tone::Neutral,
    }
}

pub fn section_card(title: &str, content: impl IntoElement, cx: &App) -> Div {
    let colors = &cx.theme().colors;
    div()
        .flex()
        .flex_col()
        .gap_3()
        .p_4()
        .w_full()
        .min_w_0()
        .rounded_lg()
        .border_1()
        .border_color(colors.border)
        .bg(colors.surface)
        .child(
            div()
                .text_size(px(14.0))
                .font_weight(FontWeight::SEMIBOLD)
                .text_color(colors.fg)
                .child(title.to_string()),
        )
        .child(content)
}

pub fn labeled_field(label: &str, field: impl IntoElement, cx: &App) -> Div {
    let colors = &cx.theme().colors;
    div()
        .flex()
        .flex_col()
        .gap_1()
        .w_full()
        .child(
            div()
                .text_size(px(12.0))
                .text_color(colors.fg_muted)
                .child(label.to_string()),
        )
        .child(field)
}

pub fn text_block(text: impl Into<String>, color: gpui::Hsla, size: f32) -> Div {
    div()
        .text_size(px(size))
        .text_color(color)
        .child(text.into())
}

pub fn muted_hint(text: impl Into<String>, cx: &App) -> Div {
    text_block(text.into(), cx.theme().colors.fg_muted, 12.0)
}


pub fn table_scroll(id: impl Into<ElementId>, table: ely_core::tables::Table) -> impl IntoElement {
    div()
        .id(id)
        .w_full()
        .min_w_0()
        .overflow_x_scroll()
        .child(table)
}


/// Badge inside a table cell or flex-col parent: the flex-row wrapper takes full
/// block width while the Badge keeps its natural content width (no full-row bar).
pub fn cell_badge(label: impl Into<gpui::SharedString>, tone: Tone) -> Div {
    div().flex().items_center().child(Badge::new(label).tone(tone))
}
