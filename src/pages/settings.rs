use ely_core::buttons::Button;
use ely_core::forms::{Choice, Select, Switch};
use ely_core::theme::{ActiveTheme, Mode, Theme};
use gpui::{AnyElement, Context, IntoElement, ParentElement, Styled, div, px};

use crate::app::KafkaApp;
use crate::i18n::{ch, tr};
use crate::ui_helpers::section_card;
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
        .child(div().w(px(280.0)).child(crate::ui_helpers::labeled_field(ch("界面语言 / Language", "Language / 界面语言"), lang_sel, cx)))
        .child(div().w(px(280.0)).child(crate::ui_helpers::labeled_field(tr("界面外观主题"), theme_sel, cx)));

    let root = div()
        .flex()
        .flex_col()
        .gap_3()
        .child(
            div()
                .flex()
                .items_center()
                .justify_between()
                .child(page_title(ch("偏好设置", "Preferences")))
                .child(Button::new("settings-back", ch("← 返回", "← Back")).on_click({
                    let v = view.clone();
                    move |_, _, cx| v.update(cx, |v, cx| v.go_back(cx))
                })),
        )
        .child(section_card(ch("外观与语言", "Appearance & Language"), appearance, cx))
        .child(section_card(
            ch("版本与更新", "Version & Updates"),
            div()
                .flex()
                .flex_col()
                .gap_3()
                .child(Switch::new("settings-auto-update", app.settings.auto_check_update)
                    .label(ch("启动时自动检查新版本（有更新时提示）", "Automatically check for updates at startup"))
                    .on_change({
                        let v = view.clone();
                        move |on, _, cx| {
                            v.update(cx, |v, cx| {
                                v.settings.auto_check_update = on;
                                let core = v.core.clone();
                                let st = v.settings.clone();
                                v.spawn_bg(cx, async move { core.set_settings(st).await }, |_, _, _| {});
                                cx.notify();
                            });
                        }
                    }))
                .child(
                    div()
                        .flex()
                        .items_center()
                        .gap_3()
                        .child(div().text_size(gpui::px(12.5)).child(format!("{} v{}", ch("当前版本", "Current version"), env!("CARGO_PKG_VERSION"))))
                        .child(Button::new("settings-check-update", ch("检查更新", "Check for Updates")).on_click({
                            let v = view.clone();
                            move |_, _, cx| {
                                v.update(cx, |v, cx| {
                                    v.check_for_update(true, cx);
                                });
                            }
                        }))
                        .children(if app.upd_has_new_version() {
                            Some(div().text_size(gpui::px(12.0)).text_color(cx.theme().colors.accent).child(ch("有新版本可用", "New version available")))
                        } else {
                            None
                        }),
                ),
            cx,
        ));

    page_scroll("settings-scroll", root).into_any_element()
}
