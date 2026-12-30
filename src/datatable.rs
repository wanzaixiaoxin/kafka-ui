use std::cmp::Ordering;

use ely_core::buttons::{Button, ButtonVariant};
use ely_core::forms::{Choice, Select};
use ely_core::theme::{ActiveTheme, ControlSize};
use gpui::{
    AnyElement, Context, FontWeight, InteractiveElement, IntoElement, ParentElement,
    StatefulInteractiveElement, Styled, div, px,
};

use crate::app::KafkaApp;
use crate::i18n::ch;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ColWidth {
    Fixed(f32),
    Flex,
}

pub struct Column {
    pub label: String,
    pub sort_key: &'static str,
    pub width: ColWidth,
}

impl Column {
    pub fn new(label: impl Into<String>, sort_key: &'static str, width: ColWidth) -> Self {
        Self {
            label: label.into(),
            sort_key,
            width,
        }
    }
}

#[derive(Clone, Debug)]
pub struct TableViewState {
    pub page: usize,
    pub page_size: usize,
    pub sort_by: String,
    pub sort_desc: bool,
}

impl Default for TableViewState {
    fn default() -> Self {
        Self {
            page: 1,
            page_size: 20,
            sort_by: String::new(),
            sort_desc: false,
        }
    }
}

pub fn cmp_text(a: &str, b: &str, desc: bool) -> Ordering {
    let r = a.to_lowercase().cmp(&b.to_lowercase());
    if desc { r.reverse() } else { r }
}

pub fn cmp_num_str(a: &str, b: &str, desc: bool) -> Ordering {
    let ai = a.parse::<i64>().unwrap_or(0);
    let bi = b.parse::<i64>().unwrap_or(0);
    let r = ai.cmp(&bi);
    if desc { r.reverse() } else { r }
}

fn effective_page(st: &TableViewState, total_items: usize) -> (usize, usize, usize, usize) {
    let size = st.page_size.max(1);
    let max_page = ((total_items + size - 1) / size).max(1);
    let page = st.page.clamp(1, max_page);
    let start = (page - 1) * size;
    let end = (start + size).min(total_items);
    (page, max_page, start, end)
}

impl KafkaApp {
    fn ts_key(&self, table_id: &str) -> String {
        format!("{}:{}", self.window_token, table_id)
    }

    pub(crate) fn tv_state(&self, table_id: &str) -> TableViewState {
        self.table_states
            .get(&self.ts_key(table_id))
            .cloned()
            .unwrap_or_default()
    }

    pub(crate) fn tv_toggle_sort(&mut self, table_id: &str, field: &str) {
        let key = self.ts_key(table_id);
        let cur = self.table_states.get(&key).cloned().unwrap_or_default();
        let (next_sort, next_desc) = if cur.sort_by == field {
            (cur.sort_by, !cur.sort_desc)
        } else {
            (field.to_string(), false)
        };
        self.table_states.insert(
            key,
            TableViewState {
                page: 1,
                page_size: cur.page_size,
                sort_by: next_sort,
                sort_desc: next_desc,
            },
        );
    }

    pub(crate) fn tv_set_page(&mut self, table_id: &str, page: usize) {
        let key = self.ts_key(table_id);
        let mut st = self.tv_state(table_id);
        st.page = page.max(1);
        self.table_states.insert(key, st);
    }

    pub(crate) fn tv_set_page_size(&mut self, table_id: &str, size: usize) {
        let key = self.ts_key(table_id);
        let mut st = self.tv_state(table_id);
        st.page_size = size.clamp(5, 1000);
        st.page = 1;
        self.table_states.insert(key, st);
    }

    pub(crate) fn tv_sort(&self, table_id: &str, def_key: &str, def_desc: bool) -> (String, bool) {
        let st = self.tv_state(table_id);
        if st.sort_by.is_empty() {
            (def_key.to_string(), def_desc)
        } else {
            (st.sort_by, st.sort_desc)
        }
    }

    pub(crate) fn tv_reset_page(&mut self, table_id: &str) {
        let key = self.ts_key(table_id);
        let mut st = self.tv_state(table_id);
        st.page = 1;
        self.table_states.insert(key, st);
    }

    pub(crate) fn page_slice<T: Clone>(&self, table_id: &str, items: Vec<T>) -> Vec<T> {
        let st = self.tv_state(table_id);
        let (_, _, start, end) = effective_page(&st, items.len());
        items[start..end].to_vec()
    }
}

fn apply_width<E: Styled>(el: E, w: ColWidth) -> E {
    match w {
        ColWidth::Fixed(px_val) => el.w(px(px_val)).flex_none(),
        ColWidth::Flex => el.flex_1().min_w(px(100.0)),
    }
}

pub fn render_paged_table(
    app: &KafkaApp,
    cx: &Context<KafkaApp>,
    base_id: &str,
    columns: Vec<Column>,
    page_rows: Vec<Vec<AnyElement>>,
    total_items: usize,
    sort_by: &str,
    sort_desc: bool,
    empty_hint: &str,
) -> AnyElement {
    let st = app.tv_state(base_id);
    let (cur_page, max_page, _, _) = effective_page(&st, total_items);
    let colors = cx.theme().colors.clone();
    let view = cx.entity();

    let mut header_row = div()
        .flex()
        .w_full()
        .items_center()
        .bg(colors.sunken)
        .border_b_1()
        .border_color(colors.border)
        .text_size(px(12.0))
        .font_weight(FontWeight::MEDIUM)
        .text_color(colors.fg_muted);

    for (i, col) in columns.iter().enumerate() {
        let view_hdr = view.clone();
        if col.sort_key.is_empty() {
            let cell = div()
                .px_3()
                .py_2()
                .min_w_0()
                .overflow_hidden()
                .whitespace_nowrap()
                .text_ellipsis()
                .child(col.label.clone());
            header_row = header_row.child(apply_width(cell, col.width).into_any_element());
        } else {
            let key = col.sort_key;
            let active = sort_by == key;
            let arrow = if active {
                if sort_desc { " ↓" } else { " ↑" }
            } else { "" };
            let label = format!("{}{}", col.label, arrow);
            let base_c = base_id.to_string();
            let txt_color = if active { colors.accent } else { colors.fg_muted };
            let cell = div()
                .id(format!("{base_id}-th-{i}"))
                .px_3()
                .py_2()
                .min_w_0()
                .overflow_hidden()
                .whitespace_nowrap()
                .text_ellipsis()
                .cursor_pointer()
                .text_color(txt_color)
                .hover(|s| s.bg(colors.hover))
                .child(label)
                .on_click(move |_, _, cx| {
                    let b = base_c.clone();
                    view_hdr.update(cx, |v, cx| {
                        v.tv_toggle_sort(&b, key);
                        cx.notify();
                    });
                });
            header_row = header_row.child(apply_width(cell, col.width).into_any_element());
        }
    }

    let mut body = div().flex().flex_col().w_full().text_size(px(13.0));
    if page_rows.is_empty() {
        body = body.child(
            div()
                .w_full()
                .py_8()
                .flex()
                .justify_center()
                .text_size(px(13.0))
                .text_color(colors.fg_muted)
                .child(empty_hint.to_string()),
        );
    } else {
        for (r_idx, cells) in page_rows.into_iter().enumerate() {
            let mut row = div()
                .id(format!("{base_id}-row-{r_idx}"))
                .flex()
                .w_full()
                .items_center()
                .border_b_1()
                .border_color(colors.border)
                .when_odd_bg(r_idx % 2 == 1, colors.bg)
                .hover(|s| s.bg(colors.hover));

            for (c_idx, cell) in cells.into_iter().enumerate() {
                let w = columns.get(c_idx).map(|c| c.width).unwrap_or(ColWidth::Flex);
                let wrapped = div()
                    .px_3()
                    .py(px(3.0))
                    .overflow_hidden()
                    .flex()
                    .items_center()
                    .min_w_0()
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .overflow_hidden()
                            .whitespace_nowrap()
                            .text_ellipsis()
                            .child(cell),
                    );
                row = row.child(apply_width(wrapped, w));
            }
            body = body.child(row);
        }
    }

    let min_table_w: f32 = columns
        .iter()
        .map(|c| match c.width {
            ColWidth::Fixed(w) => w,
            ColWidth::Flex => 100.0,
        })
        .sum();
    // Sidebar 168 + page padding 32 + card padding/border 34 = 234; leave 2px slack for rounding.
    let table_w = (app.viewport_width - 236.0).max(min_table_w);

    let table_scroll = div()
        .id(format!("{base_id}-tbl-scroll"))
        .w_full()
        .min_w_0()
        .overflow_x_scroll()
        .child(
            div()
                .flex()
                .flex_col()
                .w(px(table_w))
                .child(header_row)
                .child(body),
        );

    // Pager bar
    let size_choices = vec![
        Choice::new("20", format!("20 {}", ch("条/页", "rows/page"))),
        Choice::new("50", format!("50 {}", ch("条/页", "rows/page"))),
        Choice::new("100", format!("100 {}", ch("条/页", "rows/page"))),
        Choice::new("200", format!("200 {}", ch("条/页", "rows/page"))),
    ];
    let base_ps = base_id.to_string();
    let view_ps = view.clone();
    let size_sel = Select::new(format!("{base_id}-psize"), size_choices)
        .selected(st.page_size.to_string())
        .size(ControlSize::Sm)
        .on_change(move |val, _, cx| {
            let size = val.parse::<usize>().unwrap_or(50);
            let b = base_ps.clone();
            view_ps.update(cx, |v, cx| {
                v.tv_set_page_size(&b, size);
                cx.notify();
            });
        });

    let mk_btn = |id: String, label: &str, disabled: bool, target_page: usize| -> Button {
        let b = base_id.to_string();
        let v_btn = view.clone();
        Button::new(id, label.to_string())
            .size(ControlSize::Sm)
            .variant(ButtonVariant::Secondary)
            .disabled(disabled)
            .on_click(move |_, _, cx| {
                let b2 = b.clone();
                v_btn.update(cx, |v, cx| {
                    v.tv_set_page(&b2, target_page);
                    cx.notify();
                });
            })
    };

    let pager = div()
        .flex()
        .flex_wrap()
        .items_center()
        .justify_between()
        .gap_2()
        .px_2()
        .pt_2()
        .child(
            div()
                .flex()
                .items_center()
                .gap_3()
                .child(div().w(px(130.0)).child(size_sel))
                .child(
                    div()
                        .text_size(px(12.0))
                        .text_color(colors.fg_muted)
                        .child(format!("{} {total_items} {}", ch("共", "Total"), ch("条", "items"))),
                ),
        )
        .child(
            div()
                .flex()
                .items_center()
                .gap_1p5()
                .child(mk_btn(format!("{base_id}-p-first"), ch("首页", "First"), cur_page <= 1, 1))
                .child(mk_btn(format!("{base_id}-p-prev"), ch("上一页", "Prev"), cur_page <= 1, cur_page.saturating_sub(1)))
                .child(
                    div()
                        .px_2()
                        .text_size(px(12.0))
                        .text_color(colors.fg)
                        .child(format!("{cur_page} / {max_page}")),
                )
                .child(mk_btn(format!("{base_id}-p-next"), ch("下一页", "Next"), cur_page >= max_page, cur_page + 1))
                .child(mk_btn(format!("{base_id}-p-last"), ch("末页", "Last"), cur_page >= max_page, max_page)),
        );

    div()
        .flex()
        .flex_col()
        .w_full()
        .child(table_scroll)
        .child(pager)
        .into_any_element()
}

pub fn render_compact_pager(
    app: &KafkaApp,
    cx: &Context<KafkaApp>,
    base_id: &str,
    total_items: usize,
) -> AnyElement {
    let st = app.tv_state(base_id);
    let (cur_page, max_page, _, _) = effective_page(&st, total_items);
    let colors = cx.theme().colors.clone();
    let view = cx.entity();

    let size_choices = vec![
        Choice::new("20", format!("20 {}", ch("条/页", "rows/page"))),
        Choice::new("50", format!("50 {}", ch("条/页", "rows/page"))),
        Choice::new("100", format!("100 {}", ch("条/页", "rows/page"))),
        Choice::new("200", format!("200 {}", ch("条/页", "rows/page"))),
    ];
    let base_ps = base_id.to_string();
    let view_ps = view.clone();
    let size_sel = Select::new(format!("{base_id}-top-psize"), size_choices)
        .selected(st.page_size.to_string())
        .size(ControlSize::Sm)
        .on_change(move |val, _, cx| {
            let size = val.parse::<usize>().unwrap_or(20);
            let b = base_ps.clone();
            view_ps.update(cx, |v, cx| {
                v.tv_set_page_size(&b, size);
                cx.notify();
            });
        });

    let mk_btn = |id: String, label: &str, disabled: bool, target_page: usize| -> Button {
        let b = base_id.to_string();
        let v_btn = view.clone();
        Button::new(id, label.to_string())
            .size(ControlSize::Sm)
            .variant(ButtonVariant::Secondary)
            .disabled(disabled)
            .on_click(move |_, _, cx| {
                let b2 = b.clone();
                v_btn.update(cx, |v, cx| {
                    v.tv_set_page(&b2, target_page);
                    cx.notify();
                });
            })
    };

    div()
        .flex()
        .items_center()
        .gap_1p5()
        .child(div().w(px(118.0)).child(size_sel))
        .child(mk_btn(format!("{base_id}-top-prev"), ch("上一页", "Prev"), cur_page <= 1, cur_page.saturating_sub(1)))
        .child(
            div()
                .px_1p5()
                .text_size(px(12.0))
                .text_color(colors.fg)
                .child(format!("{cur_page} / {max_page}")),
        )
        .child(mk_btn(format!("{base_id}-top-next"), ch("下一页", "Next"), cur_page >= max_page, cur_page + 1))
        .into_any_element()
}

trait OddBg: Sized {
    fn when_odd_bg(self, cond: bool, color: gpui::Hsla) -> Self;
}

impl<T: Styled> OddBg for T {
    fn when_odd_bg(self, cond: bool, color: gpui::Hsla) -> Self {
        if cond { self.bg(color) } else { self }
    }
}
