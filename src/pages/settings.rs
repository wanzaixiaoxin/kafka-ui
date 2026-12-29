use ely_core::buttons::Button;
use ely_core::forms::{Choice, Input, Select};
use ely_core::primitives::Severity;
use ely_core::theme::{Mode, Theme};
use gpui::{AnyElement, Context, IntoElement, ParentElement, Styled, div, px};

use crate::app::KafkaApp;
use crate::i18n::{ch, tr};
use crate::pages::topic_detail::read_text;
use crate::ui_helpers::{labeled_field, muted_hint, section_card};
use super::{page_scroll, page_title};

pub fn render(app: &KafkaApp, cx: &mut Context<KafkaApp>) -> AnyElement {
    let view = cx.entity();

    let theme_sel = Select::new("settings-theme", [
        Choice::new("light", tr("浅色主题")),
        Choice::new("dark", tr("深色主题")),
    ])
    .selected(if app.settings.theme == "dark" { "dark" } else { "light" })
    .on_change({
        let v = view.clone();
        move |val, _, cx| {
            let is_dark = val.as_ref() == "dark";
            Theme::set_mode(if is_dark { Mode::Dark } else { Mode::Light }, cx);
            v.update(cx, |v, cx| {
                v.settings.theme = if is_dark { "dark".to_string() } else { "light".to_string() };
                let core = v.core.clone();
                let s = v.settings.clone();
                v.spawn_bg(cx, async move { core.set_settings(s).await }, |_, _, _| {});
                cx.notify();
            });
        }
    });

    let lang_sel = Select::new("settings-lang", [
        Choice::new("zh-CN", "简体中文"),
        Choice::new("en-US", "English"),
    ])
    .selected(if app.settings.language.starts_with("en") { "en-US" } else { "zh-CN" })
    .on_change({
        let v = view.clone();
        move |val, _, cx| {
            let lang = val.to_string();
            crate::i18n::set_language(&lang);
            v.update(cx, |v, cx| {
                v.settings.language = lang;
                let core = v.core.clone();
                let st = v.settings.clone();
                v.spawn_bg(cx, async move { core.set_settings(st).await }, |_, _, _| {});
                cx.notify();
            });
        }
    });

    let appearance = div()
        .flex()
        .flex_wrap()
        .gap_4()
        .child(div().w(px(280.0)).child(labeled_field(ch("界面语言 / Language", "Language / 界面语言"), lang_sel, cx)))
        .child(div().w(px(280.0)).child(labeled_field(tr("界面外观主题"), theme_sel, cx)));

    let prefs = div()
        .flex()
        .flex_wrap()
        .items_end()
        .gap_3()
        .child(div().w(px(260.0)).child(labeled_field(tr("消费/拉取消息最大保留条数"), Input::new(&app.set_max_msgs), cx)))
        .child(div().w(px(260.0)).child(labeled_field(tr("自动刷新间隔秒数（0 为关闭）"), Input::new(&app.set_refresh), cx)))
        .child(Button::new("settings-save", tr("保存偏好设置")).primary().on_click({
            let v = view.clone();
            move |_, _, cx| {
                v.update(cx, |view, cx| {
                    let max_m = read_text(&view.set_max_msgs, cx).trim().parse::<u32>().unwrap_or(500).clamp(100, 20000);
                    let refresh = read_text(&view.set_refresh, cx).trim().parse::<u32>().unwrap_or(0).min(3600);
                    view.settings.max_messages = max_m;
                    view.settings.auto_refresh_interval = refresh;
                    let core = view.core.clone();
                    let s = view.settings.clone();
                    view.spawn_bg(cx, async move { core.set_settings(s).await }, |view, _saved, cx| {
                        view.toast(cx, ch("设置已保存", "Settings saved"), Severity::Success);
                    });
                });
            }
        }));

    let mut root = div().flex().flex_col().gap_3();
    root = root.child(
        div()
            .flex()
            .items_center()
            .justify_between()
            .child(page_title(ch("偏好设置", "Preferences")))
            .child(Button::new("settings-back", ch("返回集群概览", "Back to Dashboard")).on_click({
                let v = view.clone();
                move |_, _, cx| v.update(cx, |v, cx| { v.page = crate::app::Page::Dashboard; cx.notify(); })
            })),
    );
    root = root.child(section_card(ch("外观与语言", "Appearance & Language"), appearance, cx));
    root = root.child(section_card(tr("偏好设置"), prefs, cx));
    let _ = muted_hint("", cx);
    page_scroll("settings-scroll", root).into_any_element()
}
