pub mod connections;
pub mod consumer;
pub mod dashboard;
pub mod feedback;
pub mod groups;
pub mod import_export;
pub mod logs;
pub mod modals;
pub mod producer;
pub mod settings;
pub mod topic_detail;
pub mod topics;

use gpui::{ElementId, InteractiveElement, StatefulInteractiveElement, IntoElement, ParentElement, Styled, div};

pub fn page_scroll(id: impl Into<ElementId>, content: impl IntoElement) -> impl IntoElement {
    div()
        .id(id)
        .size_full()
        .min_w_0()
        .overflow_y_scroll()
        .p_4()
        .flex()
        .flex_col()
        .gap_3()
        .child(content)
}

pub fn page_title(title: &str) -> gpui::Div {
    div().flex().flex_col().gap_1().child(
        div()
            .text_size(gpui::px(18.0))
            .font_weight(gpui::FontWeight::BOLD)
            .child(title.to_string()),
    )
}
