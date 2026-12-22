//! The search columns, a box to search them with, and the form that declares
//! one.

use iced::widget::{Space, column, container, pick_list, row, text, text_input};
use iced::{Center, Element, Fill, Length};

use crate::app::{Message, Refresh, Studio};
use crate::search::{Mode, Msg, drop_search_sql, set_search_sql};
use crate::theme;

use super::{GridColumn, GridLayout, ListRow, SortKey, chip, confirm, count_of, framed, list_grid, placeholder, plain_cell, primary_button, result_grid, small_button, text_of, toggle};

pub fn view(studio: &Studio) -> Element<'_, Message> {
    let page = &studio.search;
    match &page.columns {
        None => return placeholder("Search", "Reading the search columns…"),
        Some(Err(_)) => {
            return placeholder(
                "This server has no search columns",
                "search_text columns came with RasterizedDB 1.2.5, and a build may leave them out. LIKE and \
                 to_tsvector work from the QUERY page.",
            );
        }
        Some(Ok(_)) => {}
    }
    column![
        row![
            container(columns(studio)).width(Length::FillPortion(3)),
            container(declare(studio)).width(Length::FillPortion(2)),
        ]
        .spacing(10)
        .height(Length::Fixed(230.0)),
        try_it(studio),
    ]
    .spacing(10)
    .into()
}

fn columns(studio: &Studio) -> Element<'_, Message> {
    let page = &studio.search;
    let rows = page
        .listed()
        .iter()
        .map(|c| {
            let pending = match c.pending {
                Some(0) => ("up to date".to_string(), theme::OK, SortKey::number(0.0)),
                Some(n) => count_of(n),
                None => text_of(""),
            };
            ListRow {
                cells: vec![
                    text_of(c.table.clone()),
                    text_of(c.column.clone()),
                    text_of(c.configuration.clone()),
                    text_of(if c.semantic() { c.embedding.clone() } else { "words only".to_string() }),
                    pending,
                    text_of(c.declaration.clone()),
                ],
                press: Some(Message::Search(Msg::Table(c.table.clone()))),
                active: page.table.as_ref() == Some(&c.table),
            }
        })
        .collect();
    framed(
        "SEARCH COLUMNS",
        Some(small_button("REFRESH   F5", Some(Message::Search(Msg::Reload)))),
        list_grid(
            studio,
            "search:columns",
            vec![
                GridColumn::new("table", "TABLE", 140.0).flex(80.0),
                GridColumn::new("column", "COLUMN", 130.0).flex(80.0),
                GridColumn::new("configuration", "WORDS", 90.0).flex(70.0),
                GridColumn::new("embedding", "MEANING", 130.0).flex(90.0),
                GridColumn::new("pending", "ROWS TO DO", 100.0).right(),
                GridColumn::new("declaration", "DECLARED AS", 280.0).flex(150.0),
            ],
            rows,
            "No column is searched yet: pick a table on the left, then a text column on the right.",
        ),
    )
}

fn declare(studio: &Studio) -> Element<'_, Message> {
    let send = Message::Search;
    let page = &studio.search;
    let Some(table) = &studio.selected_table else {
        return framed("DECLARE ONE", None, super::faint("Pick a table on the left."));
    };
    let text_columns: Vec<String> = studio
        .columns
        .iter()
        .filter(|c| {
            let kind = c.data_type.to_ascii_lowercase();
            kind.contains("text") || kind.contains("char")
        })
        .map(|c| c.name.clone())
        .collect();
    let existing = page
        .new_column
        .as_ref()
        .filter(|c| page.listed().iter().any(|s| s.table == *table && s.column == **c));
    let mut buttons = row![Space::new().width(Fill)].spacing(6).align_y(Center);
    if let Some(column) = existing {
        buttons = buttons.push(small_button(
            "MAKE IT PLAIN TEXT",
            Some(confirm(
                "Drop the search",
                format!("`{table}.{column}` keeps its text and loses its search index."),
                drop_search_sql(table, column),
                Refresh::Search,
            )),
        ));
    }
    let sql = match &page.new_column {
        Some(column) if text_columns.contains(column) => {
            Ok(set_search_sql(table, column, if page.simple { "simple" } else { "english" }, page.semantic))
        }
        _ => Err("pick a text column".to_string()),
    };
    buttons = buttons.push(primary_button(
        if existing.is_some() { "CHANGE" } else { "MAKE SEARCHABLE" },
        sql.is_ok().then_some(send(Msg::Declare)),
    ));
    framed(
        format!("DECLARE ONE ON {table}"),
        None,
        column![
            row![
                pick_list(text_columns, page.new_column.clone(), move |c| send(Msg::NewColumn(c)))
                    .placeholder("a text column")
                    .padding([5, 8])
                    .text_size(12)
                    .width(Length::Fixed(200.0)),
                toggle("words as written (simple)", page.simple, move |v| send(Msg::Simple(v))),
            ]
            .spacing(12)
            .align_y(Center),
            toggle("by meaning too: an embedding per row, computed in the background", page.semantic, move |v| {
                send(Msg::Semantic(v))
            }),
            super::statement_preview(sql),
            buttons,
        ]
        .spacing(8)
        .into(),
    )
}

fn try_it(studio: &Studio) -> Element<'_, Message> {
    let send = Message::Search;
    let page = &studio.search;
    let form = &page.form;
    let Some(table) = &page.table else {
        return framed("SEARCH", None, super::faint("A search runs here once a column is declared."));
    };
    let mut choices = row![text("in").size(11).color(theme::TEXT_FAINT)].spacing(6).align_y(Center);
    for column in page.listed().iter().filter(|c| c.table == *table) {
        choices = choices.push(chip(
            &column.column,
            (!page.left_out.contains(&column.column)).then_some(0),
            Some(send(Msg::Column(column.column.clone()))),
        ));
    }
    choices = choices.push(Space::new().width(12)).push(text("by").size(11).color(theme::TEXT_FAINT));
    for mode in Mode::ALL {
        choices = choices.push(chip(mode.label(), (form.mode == mode).then_some(0), Some(send(Msg::Mode(mode)))));
    }
    let choices = choices
        .push(Space::new().width(12))
        .push(toggle("every word", form.all_words, move |v| send(Msg::AllWords(v))))
        .push(toggle("typos", form.typos, move |v| send(Msg::Typos(v))))
        .push(toggle("unfinished words", form.prefix, move |v| send(Msg::Prefix(v))));
    let found: Element<'_, Message> = match &page.result {
        None => super::faint("The best 50 rows appear here, with the words found marked."),
        Some(Err(why)) => {
            container(text(why.clone()).size(12).font(theme::MONO)).padding(10).width(Fill).style(theme::error_box).into()
        }
        Some(Ok(grid)) if grid.rows.is_empty() => super::faint("nothing found"),
        Some(Ok(grid)) => {
            result_grid(grid, GridLayout::new(studio, "search:found"), |_| false, |_, _, v| plain_cell(v, false), None)
        }
    };
    framed(
        format!("SEARCH {table}"),
        Some(small_button("OPEN AS SQL", page.sql().is_ok().then_some(send(Msg::ToEditor)))),
        column![
            row![
                text_input("what to look for; \"two words\" as a phrase, -word to leave out", &form.text)
                    .on_input(move |v| send(Msg::Text(v)))
                    .on_submit(send(Msg::Run))
                    .padding([7, 9])
                    .size(13)
                    .font(theme::MONO)
                    .style(theme::input),
                primary_button(if page.searching { "SEARCHING…" } else { "SEARCH" }, (!page.searching).then_some(send(Msg::Run))),
            ]
            .spacing(8)
            .align_y(Center),
            choices,
            container(found).height(Fill),
        ]
        .spacing(8)
        .into(),
    )
}
