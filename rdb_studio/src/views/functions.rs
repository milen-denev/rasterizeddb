//! The database's functions, procedures and triggers, and the form for a new
//! one.

use iced::widget::{Space, column, container, pick_list, row, scrollable, text, text_editor, text_input};
use iced::{Center, Element, Fill, Length};

use crate::app::{Message, Refresh, Studio};
use crate::functions::{EVENTS, Form, JavaScript, Language, Msg, drop_trigger_sql};
use crate::model::Flavor;
use crate::theme;

use super::{GridColumn, ListRow, chip, confirm, framed, list_grid, pill, placeholder, primary_button, small_button, text_of, toggle};

pub fn view(studio: &Studio) -> Element<'_, Message> {
    let send = Message::Functions;
    let page = &studio.functions;
    let Some(snapshot) = &page.snapshot else {
        return placeholder("Functions", "Reading the functions…");
    };
    let rows = snapshot
        .routines
        .iter()
        .map(|r| {
            let signature = r.signature();
            ListRow {
                cells: vec![
                    text_of(r.name.clone()),
                    text_of(r.arguments.clone()),
                    text_of(if r.procedure { "procedure".to_string() } else { r.result.clone() }),
                    text_of(r.language.clone()),
                ],
                active: page.picked.as_ref() == Some(&signature),
                press: Some(send(Msg::Pick(signature))),
            }
        })
        .collect();
    let list: Element<'_, Message> = match &snapshot.routines_error {
        Some(why) => container(text(why.clone()).size(12).font(theme::MONO)).padding(10).width(Fill).style(theme::error_box).into(),
        None => list_grid(
            studio,
            "functions",
            vec![
                GridColumn::new("name", "NAME", 180.0).flex(100.0),
                GridColumn::new("arguments", "ARGUMENTS", 220.0).flex(120.0),
                GridColumn::new("result", "RETURNS", 130.0).flex(80.0),
                GridColumn::new("language", "LANGUAGE", 100.0).flex(84.0),
            ],
            rows,
            "No function has been made in this database. NEW FUNCTION writes the first.",
        ),
    };
    let triggers = snapshot
        .triggers
        .iter()
        .map(|t| ListRow {
            cells: vec![
                text_of(t.name.clone()),
                text_of(t.table.clone()),
                text_of(if t.enabled { t.when.clone() } else { format!("disabled · {}", t.when) }),
                text_of(t.function.clone()),
            ],
            press: Some(confirm(
                "Drop trigger",
                format!("`{}` stops running on `{}`. Its function stays.", t.name, t.table),
                drop_trigger_sql(t),
                Refresh::Functions,
            )),
            active: false,
        })
        .collect();
    let triggers = list_grid(
        studio,
        "triggers",
        vec![
            GridColumn::new("name", "TRIGGER", 170.0).flex(100.0),
            GridColumn::new("table", "TABLE", 130.0).flex(80.0),
            GridColumn::new("when", "RUNS", 220.0).flex(130.0),
            GridColumn::new("function", "FUNCTION", 130.0).flex(90.0),
        ],
        triggers,
        if studio.flavor() == Flavor::Rasterized {
            "None listed. This server runs triggers but reports none in pg_trigger, so one may exist all the same."
        } else {
            "No table has a trigger."
        },
    );
    let left = column![
        container(framed(
            "FUNCTIONS",
            Some(
                row![
                    small_button("NEW FUNCTION", Some(send(Msg::OpenForm(true)))),
                    small_button("REFRESH   F5", Some(send(Msg::Reload))),
                ]
                .spacing(6)
                .into(),
            ),
            column![javascript(studio), container(list).height(Fill)].spacing(8).into(),
        ))
        .height(Length::FillPortion(3)),
        container(framed(
            "TRIGGERS",
            Some(text("a click drops one, after asking").size(10).color(theme::TEXT_FAINT).into()),
            triggers
        ))
        .height(Length::FillPortion(2)),
    ]
    .spacing(10)
    .width(Length::FillPortion(1));

    let right = match &page.form {
        Some(form) => new_function(studio, form),
        None => source(studio),
    };
    row![left, container(right).width(Length::FillPortion(1))].spacing(10).into()
}

/// Whether JavaScript can be written here, on a server that knows of it.
fn javascript(studio: &Studio) -> Element<'_, Message> {
    let line = |said: &'static str, press: Option<(&'static str, bool)>| {
        let mut line = row![
            pill("JAVASCRIPT", theme::TEXT_DIM),
            text(said).size(11).color(theme::TEXT_DIM).width(Fill),
        ]
        .spacing(8)
        .align_y(Center);
        if let Some((label, on)) = press {
            line = line.push(small_button(label, Some(Message::Functions(Msg::EnableJs(on)))));
        }
        line.into()
    };
    match studio.javascript() {
        JavaScript::Absent => Space::new().height(0).into(),
        JavaScript::NotBuilt => line("this server was built without JavaScript functions", None),
        JavaScript::Off => line("off (js.enabled); a preview", Some(("TURN ON", true))),
        JavaScript::On => line("on; a preview", Some(("TURN OFF", false))),
    }
}

fn source(studio: &Studio) -> Element<'_, Message> {
    let Some(routine) = studio.functions.routine() else {
        return framed("SOURCE", None, super::faint("Pick a function to read it."));
    };
    let sql = routine.create_sql();
    framed(
        routine.signature(),
        Some(
            row![
                small_button("EDIT IN A TAB", Some(Message::Functions(Msg::Edit))),
                small_button(
                    "DROP",
                    Some(confirm(
                        if routine.procedure { "Drop procedure" } else { "Drop function" },
                        format!("{} is removed. A trigger or a view that calls it stops working.", routine.signature()),
                        routine.drop_sql(),
                        Refresh::Functions,
                    )),
                ),
            ]
            .spacing(6)
            .into(),
        ),
        scrollable(text(sql).size(12).font(theme::MONO).color(theme::TEXT).width(Fill))
            .height(Fill)
            .style(theme::scroller)
            .into(),
    )
}

fn new_function<'a>(studio: &'a Studio, form: &'a Form) -> Element<'a, Message> {
    let send = Message::Functions;
    let mut languages = row![].spacing(6);
    for language in Language::ALL {
        if language == Language::JavaScript && studio.javascript() == JavaScript::Absent {
            continue;
        }
        let usable = language != Language::JavaScript || studio.javascript() == JavaScript::On;
        languages = languages.push(chip(
            language.label(),
            (form.language == language).then_some(0),
            usable.then_some(send(Msg::Language(language))),
        ));
    }
    languages = languages.push(toggle("for a trigger", form.trigger, move |v| send(Msg::Trigger(v))));
    let mut top = column![super::field("Name", &form.name, move |v| send(Msg::Name(v))), languages].spacing(10);
    if form.trigger {
        let tables: Vec<String> = studio.tables.iter().map(|t| t.name.clone()).collect();
        let mut events = row![
            pick_list(tables, form.table.clone(), move |t| send(Msg::Table(t)))
                .placeholder("on no table yet")
                .padding([5, 8])
                .text_size(12)
                .width(Length::Fixed(180.0)),
            chip("BEFORE", form.before.then_some(0), Some(send(Msg::Before(true)))),
            chip("AFTER", (!form.before).then_some(0), Some(send(Msg::Before(false)))),
        ]
        .spacing(6)
        .align_y(Center);
        for (at, event) in EVENTS.into_iter().enumerate() {
            events = events.push(toggle(event, form.events[at], move |v| send(Msg::Event(at, v))));
        }
        top = top.push(events);
    } else {
        top = top.push(
            row![
                super::field("Arguments", &form.arguments, move |v| send(Msg::Arguments(v))),
                column![
                    text("Returns").size(11).font(theme::MONO).color(theme::TEXT_DIM),
                    text_input("int", &form.returns)
                        .on_input(move |v| send(Msg::Returns(v)))
                        .padding([6, 8])
                        .size(13)
                        .font(theme::MONO)
                        .style(theme::input)
                        .width(Length::Fixed(160.0)),
                ]
                .spacing(4),
            ]
            .spacing(10),
        );
    }
    framed(
        "NEW FUNCTION",
        Some(small_button("CLOSE", Some(send(Msg::OpenForm(false))))),
        column![
            top,
            text("Body").size(11).font(theme::MONO).color(theme::TEXT_DIM),
            text_editor(&form.body)
                .on_action(move |a| send(Msg::Body(a)))
                .font(theme::MONO)
                .size(13)
                .padding(8)
                .height(Fill)
                .style(theme::editor),
            super::statement_preview(form.sql()),
            row![
                text("replaces a function of the same name and arguments").size(10).color(theme::TEXT_FAINT),
                Space::new().width(Fill),
                primary_button("CREATE", form.sql().is_ok().then_some(send(Msg::Create))),
            ]
            .align_y(Center),
        ]
        .spacing(8)
        .into(),
    )
}
