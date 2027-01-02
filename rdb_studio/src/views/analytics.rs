//! The ANALYTICS page: how each table is kept and what it takes, analytics
//! tables with their options and jobs, summaries, settling tables, and
//! `.crdb` files in and out.

use iced::widget::{Space, column, container, pick_list, row, scrollable, text, text_input};
use iced::{Center, Element, Fill, Length};

use crate::analytics::{Footprint, Method, Msg, OptionKey, Relation, Section, Snapshot, SummaryField};
use crate::app::{Message, ModalKind, Refresh, Studio};
use crate::model::{bytes, count, duration};
use crate::theme;

use super::{
    GridColumn, ListRow, SortKey, bytes_of, chip, confirm, count_of, framed, list_grid, options_form, placeholder,
    primary_button, small_button, statement_preview, text_of, toggle,
};

fn send(msg: Msg) -> Message {
    Message::Analytics(msg)
}

pub fn view(studio: &Studio) -> Element<'_, Message> {
    let page = &studio.analytics;
    let Some(snapshot) = &page.snapshot else {
        return placeholder("Analytics", "Reading how the tables are kept…");
    };
    if !snapshot.supported {
        return placeholder(
            "This server has no columnar tables",
            "They came with RasterizedDB 1.2.9, as a preview. Nothing on this page works without them.",
        );
    }
    let mut sections = row![].spacing(6).align_y(Center);
    for section in Section::ALL {
        let badge = match section {
            Section::Tables => snapshot.tables.len(),
            Section::Summaries => snapshot.summaries.len(),
            Section::Settling => snapshot.settling.len(),
            Section::Storage | Section::Transfer => 0,
        };
        let label = if badge > 0 { format!("{} · {badge}", section.label()) } else { section.label().to_string() };
        sections = sections.push(chip(&label, (page.section == section).then_some(0), Some(send(Msg::Section(section)))));
    }
    if let Some(running) = &page.transfer.running
        && page.section != Section::Transfer
    {
        sections = sections.push(text(running.what.clone()).size(11).font(theme::MONO).color(theme::WARN));
    }
    let does = row![super::preview_badge()].spacing(6).align_y(Center)
        .push(Space::new().width(Fill))
        .push(text(if page.loading { "reading…" } else { "" }).size(11).color(theme::TEXT_FAINT))
        .push(small_button("NEW ANALYTICS TABLE", Some(Message::OpenModal(ModalKind::CreateAnalyticsTable))))
        .push(small_button("NEW SETTLING TABLE", Some(Message::OpenModal(ModalKind::CreateSettlingTable))))
        .push(small_button("REFRESH   F5", Some(send(Msg::Reload))));
    let body = match page.section {
        Section::Storage => storage(studio, snapshot),
        Section::Tables => tables(studio, snapshot),
        Section::Summaries => summaries(studio, snapshot),
        Section::Settling => settling(studio, snapshot),
        Section::Transfer => transfer(studio, snapshot),
    };
    column![sections, does, body].spacing(8).into()
}

fn percent(share: f64) -> String {
    // 99.96 % is not all of it.
    if share < 1.0 && share > 0.999 { ">99.9 %".to_string() } else { format!("{:.0} %", share * 100.0) }
}

fn method_colour(method: Method) -> iced::Color {
    match method {
        Method::Rows => theme::TEXT_DIM,
        Method::Columnar => theme::SYN_TYPE,
        Method::ColumnOnly => theme::SYN_TABLE,
    }
}

/// How a table with partitions of its own is kept: by what most would call
/// it, an analytics table.
fn kept_as(relation: &Relation) -> (String, iced::Color, SortKey) {
    let label = if relation.option("analytics").is_some() {
        "ANALYTICS".to_string()
    } else {
        relation.method.label().to_string()
    };
    let colour = if relation.option("analytics").is_some() { theme::RUST } else { method_colour(relation.method) };
    let key = SortKey::text(&label);
    (label, colour, key)
}

fn footprint_cells(sum: &Footprint) -> Vec<(String, iced::Color, SortKey)> {
    vec![
        count_of(sum.row_groups),
        count_of(sum.in_columns),
        count_of(sum.outside),
        match sum.covered() {
            Some(share) => (percent(share), if share < 0.5 { theme::WARN } else { theme::TEXT }, SortKey::number(share)),
            None => text_of(""),
        },
        bytes_of(sum.columnar_bytes),
        match sum.bytes_per_row() {
            Some(per) => (format!("{per:.1} B"), theme::TEXT, SortKey::number(per)),
            None => text_of(""),
        },
        bytes_of(sum.row_bytes),
    ]
}

/// A partition's bound: the day alone where it is one's first instant, which
/// all but the shortest partitions' are.
fn day(at: &str) -> &str {
    at.strip_suffix(" 00:00:00+00").unwrap_or(at)
}

fn footprint_columns() -> Vec<GridColumn> {
    vec![
        GridColumn::new("groups", "ROW GROUPS", 100.0).right(),
        GridColumn::new("in_columns", "ROWS IN COLUMNS", 130.0).right(),
        GridColumn::new("outside", "NOT YET", 100.0).right(),
        GridColumn::new("covered", "COVERED", 84.0).right(),
        GridColumn::new("columnar_bytes", "COLUMN FILES", 110.0).right(),
        GridColumn::new("per_row", "PER ROW", 84.0).right(),
        GridColumn::new("row_bytes", "ROW FILES", 100.0).right(),
    ]
}

// ---------------------------------------------------------------------------
// STORAGE
// ---------------------------------------------------------------------------

fn storage<'a>(studio: &'a Studio, snapshot: &'a Snapshot) -> Element<'a, Message> {
    let picked = studio.analytics.picked.as_deref();
    let rows = snapshot
        .own_tables()
        .map(|r| {
            let sum = snapshot.footprint(&r.name);
            let mut cells = vec![text_of(r.name.clone()), kept_as(r), count_of(sum.partitions as u64)];
            // The catalogue lists column copies; a plain table has none, and
            // its size is on the TABLES page.
            if sum.partitions == 0 {
                cells.extend((0..7).map(|_| text_of("")));
            } else {
                cells.extend(footprint_cells(&sum));
            }
            ListRow { cells, press: Some(send(Msg::Pick(r.name.clone()))), active: picked == Some(r.name.as_str()) }
        })
        .collect();
    let mut columns = vec![
        GridColumn::new("name", "TABLE", 190.0).flex(120.0),
        GridColumn::new("kept", "KEPT AS", 110.0).flex(90.0),
        GridColumn::new("partitions", "PARTITIONS", 96.0).right(),
    ];
    columns.extend(footprint_columns());
    let list = framed(
        "HOW EACH TABLE IS KEPT",
        Some(
            text("NOT YET: written since the column copy was, and read from the rows until it is brought up to date")
                .size(10)
                .color(theme::TEXT_FAINT)
                .into(),
        ),
        list_grid(studio, "analytics:storage", columns, rows, "This database has no table."),
    );
    let Some(relation) = picked.and_then(|p| snapshot.relation(p)) else { return list };
    column![
        container(list).height(Length::FillPortion(2)),
        container(one_table(studio, snapshot, relation)).height(Length::FillPortion(3)),
    ]
    .spacing(10)
    .into()
}

fn one_table<'a>(studio: &'a Studio, snapshot: &'a Snapshot, relation: &'a Relation) -> Element<'a, Message> {
    let analytics = relation.option("analytics").is_some();
    let mut convert = row![text("KEEP AS").size(10).font(theme::MONO).color(theme::TEXT_FAINT)].spacing(6).align_y(Center);
    for method in Method::ALL {
        let now = relation.method == method;
        // An analytics table converts partition by partition, by its options.
        convert = convert.push(chip(
            method.label(),
            (now && !analytics).then_some(0),
            (!now && !analytics).then(|| send(Msg::Convert(relation.name.clone(), method))),
        ));
    }
    if analytics {
        convert = convert.push(
            small_button("ITS OPTIONS", Some(send(Msg::Section(Section::Tables)))),
        );
    }

    let stored: Element<'_, Message> = match &studio.analytics.columns {
        Some((table, Ok(columns))) if *table == relation.name && !columns.is_empty() => {
            let all: u64 = columns.iter().map(|c| c.bytes).sum();
            let rows = columns
                .iter()
                .map(|c| {
                    let share = if all > 0 { c.bytes as f64 / all as f64 } else { 0.0 };
                    ListRow {
                        cells: vec![
                            text_of(c.name.clone()),
                            bytes_of(c.bytes),
                            (percent(share), if share >= 0.5 { theme::WARN } else { theme::TEXT_DIM }, SortKey::number(share)),
                            count_of(c.nulls),
                            text_of(c.encodings.clone()),
                        ],
                        press: None,
                        active: false,
                    }
                })
                .collect();
            list_grid(
                studio,
                "analytics:columns",
                vec![
                    GridColumn::new("name", "COLUMN", 160.0),
                    GridColumn::new("bytes", "SIZE", 90.0).right(),
                    GridColumn::new("share", "SHARE", 70.0).right(),
                    GridColumn::new("nulls", "NULLS", 90.0).right(),
                    GridColumn::new("encodings", "ENCODINGS, AND THE CHUNKS THAT USE THEM", 420.0).flex(200.0),
                ],
                rows,
                "",
            )
        }
        Some((table, Err(why))) if *table == relation.name => {
            container(text(why.clone()).size(12).font(theme::MONO)).padding(10).width(Fill).style(theme::error_box).into()
        }
        Some((table, _)) if *table == relation.name => super::faint(match relation.method {
            Method::Rows if !analytics => "Kept in rows: there are no column files to look into.",
            _ => "No row group has been written yet. They are made in the background once rows settle.",
        }),
        _ => super::faint("reading…"),
    };

    let mut parts: Vec<&crate::analytics::Partition> =
        snapshot.partitions.iter().filter(|p| p.table == relation.name).collect();
    parts.sort_by(|a, b| b.from.cmp(&a.from));
    let body: Element<'_, Message> = if parts.len() > 1 {
        let rows = parts
            .into_iter()
            .map(|p| {
                let method = snapshot.relation(&p.name).map(|r| r.method);
                let mut cells = vec![
                    text_of(p.name.clone()),
                    text_of(day(&p.from)),
                    text_of(day(&p.to)),
                    match method {
                        Some(m) => (m.label().to_string(), method_colour(m), SortKey::text(m.label())),
                        None => text_of(""),
                    },
                ];
                cells.extend(footprint_cells(&Footprint::of(std::iter::once(p))));
                ListRow { cells, press: None, active: false }
            })
            .collect();
        let mut columns = vec![
            GridColumn::new("name", "PARTITION", 200.0).flex(130.0),
            GridColumn::new("from", "FROM", 160.0).flex(84.0),
            GridColumn::new("to", "TO", 160.0).flex(84.0),
            GridColumn::new("kept", "KEPT AS", 110.0).flex(90.0),
        ];
        columns.extend(footprint_columns());
        column![
            container(list_grid(studio, "analytics:partitions", columns, rows, "")).height(Length::FillPortion(1)),
            container(stored).height(Length::FillPortion(1)),
        ]
        .spacing(8)
        .into()
    } else {
        stored
    };
    framed(relation.name.clone(), Some(convert.into()), body)
}

// ---------------------------------------------------------------------------
// ANALYTICS TABLES
// ---------------------------------------------------------------------------

fn tables<'a>(studio: &'a Studio, snapshot: &'a Snapshot) -> Element<'a, Message> {
    if snapshot.tables.is_empty() {
        return placeholder(
            "No analytics table yet",
            "An analytics table is partitioned by its time column. Old partitions move into columns on their own, and \
             are dropped once they are past the retention. NEW ANALYTICS TABLE makes one.",
        );
    }
    let page = &studio.analytics;
    let picked = page.picked.as_deref();
    let rows = snapshot
        .tables
        .iter()
        .map(|t| ListRow {
            cells: vec![
                text_of(t.name.clone()),
                text_of(t.time_column.clone()),
                text_of(t.partition_interval.clone()),
                count_of(t.partitions),
                text_of(day(&t.from)),
                text_of(day(&t.to)),
                count_of(t.in_columns),
                count_of(t.outside),
                bytes_of(t.columnar_bytes),
                bytes_of(t.row_bytes),
            ],
            press: Some(send(Msg::Pick(t.name.clone()))),
            active: picked == Some(t.name.as_str()),
        })
        .collect();
    let list = framed(
        "ANALYTICS TABLES",
        None,
        list_grid(
            studio,
            "analytics:tables",
            vec![
                GridColumn::new("name", "TABLE", 170.0).flex(110.0),
                GridColumn::new("time", "TIME", 90.0).flex(50.0),
                GridColumn::new("interval", "PER PARTITION", 110.0),
                GridColumn::new("partitions", "PARTITIONS", 96.0).right(),
                GridColumn::new("from", "FROM", 160.0).flex(84.0),
                GridColumn::new("to", "TO", 160.0).flex(84.0),
                GridColumn::new("in_columns", "ROWS IN COLUMNS", 130.0).right(),
                GridColumn::new("outside", "NOT YET", 100.0).right(),
                GridColumn::new("columnar_bytes", "COLUMN FILES", 110.0).right(),
                GridColumn::new("row_bytes", "ROW FILES", 100.0).right(),
            ],
            rows,
            "",
        ),
    );
    let options: Element<'_, Message> = match (&page.options, page.options_sql()) {
        (Some(options), Some(sql)) => column![
            options_form(options, &OptionKey::CHANGEABLE, |key, v| send(Msg::Option(key, v))),
            row![
                container(statement_preview(sql.clone())).width(Fill),
                primary_button("APPLY", sql.is_ok().then_some(send(Msg::ApplyOptions))),
            ]
            .spacing(8)
            .align_y(Center),
        ]
        .spacing(8)
        .into(),
        _ => super::faint("Pick an analytics table to change its options."),
    };
    let jobs = snapshot
        .jobs
        .iter()
        .map(|j| ListRow {
            cells: vec![
                text_of(j.table.clone()),
                text_of(j.job.clone()),
                (duration(std::time::Duration::from_secs(j.every_seconds)), theme::TEXT_DIM, SortKey::number(j.every_seconds as f64)),
                text_of(if j.last_run.is_empty() { "not yet".to_string() } else { j.last_run.clone() }),
                (j.last_took_ms.clone(), theme::TEXT_DIM, SortKey::cell(Some(&j.last_took_ms))),
                (j.last_partitions.clone(), theme::TEXT_DIM, SortKey::cell(Some(&j.last_partitions))),
                text_of(j.next_run.clone()),
                (j.last_error.clone(), theme::BAD, SortKey::text(&j.last_error)),
            ],
            press: None,
            active: false,
        })
        .collect();
    let jobs = list_grid(
        studio,
        "analytics:jobs",
        vec![
            GridColumn::new("table", "TABLE", 140.0).flex(100.0),
            GridColumn::new("job", "JOB", 130.0).flex(80.0),
            GridColumn::new("every", "EVERY", 80.0).right(),
            GridColumn::new("last", "LAST RUN", 170.0),
            GridColumn::new("took", "TOOK MS", 84.0).right(),
            GridColumn::new("parts", "PARTITIONS", 96.0).right(),
            GridColumn::new("next", "NEXT RUN", 170.0),
            GridColumn::new("error", "LAST ERROR", 320.0).flex(110.0),
        ],
        jobs,
        "No job is scheduled.",
    );
    column![
        container(list).height(Length::FillPortion(2)),
        container(framed(
            format!("OPTIONS OF {}", picked.unwrap_or("—")),
            None,
            scrollable(options).spacing(8).style(theme::scroller).into()
        ))
        .height(Length::Fixed(250.0)),
        container(framed("BACKGROUND JOBS", None, jobs)).height(Length::FillPortion(2)),
    ]
    .spacing(10)
    .into()
}

// ---------------------------------------------------------------------------
// SUMMARIES
// ---------------------------------------------------------------------------

fn summaries<'a>(studio: &'a Studio, snapshot: &'a Snapshot) -> Element<'a, Message> {
    let mut list = column![].spacing(8);
    for summary in &snapshot.summaries {
        list = list.push(
            container(
                column![
                    row![
                        text(summary.name.clone()).size(13).font(theme::MONO).color(theme::TEXT),
                        text(format!("brought up to date every {}", summary.every)).size(11).color(theme::TEXT_DIM),
                        Space::new().width(Fill),
                        small_button("REFRESH NOW", Some(send(Msg::RefreshSummary(summary.name.clone())))),
                        small_button(
                            "DROP",
                            Some(confirm(
                                "Drop summary",
                                format!("`{}` and what it has summed up are removed. Its source keeps its rows.", summary.name),
                                format!("DROP MATERIALIZED VIEW {}", crate::dialect::quote_ident(&summary.name)),
                                Refresh::Analytics,
                            )),
                        ),
                    ]
                    .spacing(8)
                    .align_y(Center),
                    text(summary.definition.trim().to_string()).size(11).font(theme::MONO).color(theme::TEXT_DIM),
                ]
                .spacing(6),
            )
            .padding(10)
            .width(Fill)
            .style(theme::tile),
        );
    }
    if snapshot.summaries.is_empty() {
        list = list.push(super::faint(
            "A summary is a materialized view that takes in new rows on its own, and is read as a small table.",
        ));
    }
    let form = &studio.analytics.summary;
    let sources: Vec<String> = snapshot.tables.iter().map(|t| t.name.clone()).collect();
    let input = |label: &'static str, hint: &'static str, value: &'a str, field: SummaryField| -> Element<'a, Message> {
        column![
            text(label).size(11).font(theme::MONO).color(theme::TEXT_DIM),
            text_input(hint, value)
                .on_input(move |v| send(Msg::Summary(field, v)))
                .padding([6, 8])
                .size(12)
                .font(theme::MONO)
                .style(theme::input),
        ]
        .spacing(3)
        .into()
    };
    let sql = form.sql();
    let builder: Element<'_, Message> = if sources.is_empty() {
        super::faint("A summary reads an analytics table, and this database has none yet.")
    } else {
        scrollable(
            column![
                column![
                    text("Of").size(11).font(theme::MONO).color(theme::TEXT_DIM),
                    pick_list(sources, Some(form.source.clone()).filter(|s| !s.is_empty()), |t| {
                        send(Msg::SummarySource(t))
                    })
                    .padding([6, 8])
                    .text_size(12)
                    .width(Fill),
                ]
                .spacing(3),
                input("Name", "events_hourly", &form.name, SummaryField::Name),
                row![
                    input("One row per", "1 hour", &form.bucket, SummaryField::Bucket),
                    input("Of the column", "ts", &form.time, SummaryField::Time),
                    input("Brought up to date every", "1 hour", &form.every, SummaryField::Every),
                ]
                .spacing(8),
                input("And per (columns, by commas)", "site, kind", &form.group_by, SummaryField::GroupBy),
                input("Aggregates (count(*) is always kept)", "sum(value), max(ms)", &form.aggregates, SummaryField::Aggregates),
                input("Only rows where", "kind <> 'test'", &form.filter, SummaryField::Filter),
                statement_preview(sql.clone()),
                row![
                    Space::new().width(Fill),
                    primary_button("CREATE SUMMARY", sql.is_ok().then_some(send(Msg::CreateSummary))),
                ],
            ]
            .spacing(10),
        )
        .style(theme::scroller)
        .into()
    };
    row![
        container(framed("SUMMARIES", None, scrollable(list).spacing(8).height(Fill).style(theme::scroller).into()))
            .width(Length::FillPortion(3)),
        container(framed("NEW SUMMARY", None, builder)).width(Length::FillPortion(2)),
    ]
    .spacing(10)
    .into()
}

// ---------------------------------------------------------------------------
// SETTLING
// ---------------------------------------------------------------------------

fn settling<'a>(studio: &'a Studio, snapshot: &'a Snapshot) -> Element<'a, Message> {
    if snapshot.settling.is_empty() {
        return placeholder(
            "No settling table yet",
            "Its rows change like any table's until the rule you write holds for them; then they move into columns, \
             where they are small, fast to add up and final. NEW SETTLING TABLE makes one.",
        );
    }
    let page = &studio.analytics;
    let mut list = column![].spacing(4);
    for table in &snapshot.settling {
        let settled = snapshot.footprint(&table.settled());
        let active = page.picked.as_deref() == Some(table.name.as_str());
        list = list.push(
            iced::widget::button(
                column![
                    text(table.name.clone()).size(13).font(theme::MONO),
                    text(format!(
                        "{} settled in {} · read both as {}",
                        count(settled.in_columns + settled.outside),
                        bytes(settled.columnar_bytes),
                        table.all()
                    ))
                    .size(10)
                    .color(theme::TEXT_DIM),
                ]
                .spacing(2),
            )
            .width(Fill)
            .padding([6, 8])
            .style(theme::tree_item(active))
            .on_press(send(Msg::Pick(table.name.clone()))),
        );
    }
    let picked = snapshot.settling.iter().find(|t| page.picked.as_deref() == Some(t.name.as_str()));
    let right: Element<'_, Message> = match picked {
        None => framed("RULE", None, super::faint("Pick a settling table on the left.")),
        Some(table) => {
            let sql = crate::analytics::alter_rule_sql(&table.name, &page.rule);
            let counted: Element<'_, Message> = match &page.rule_preview {
                None => text("PREVIEW counts the rows a rule would move, and moves none.").size(11).color(theme::TEXT_FAINT).into(),
                Some(Err(why)) => container(text(why.clone()).size(12).font(theme::MONO)).padding(8).width(Fill).style(theme::error_box).into(),
                Some(Ok((settles, all))) => text(format!(
                    "{} of the {} rows still in `{}` would settle now.",
                    count(*settles),
                    count(*all),
                    table.name
                ))
                .size(12)
                .color(theme::OK)
                .into(),
            };
            framed(
                format!("RULE OF {}", table.name),
                Some(
                    row![
                        small_button("SETTLE NOW", Some(send(Msg::Settle(table.name.clone())))),
                        small_button(
                            "DROP",
                            Some(confirm(
                                "Drop settling table",
                                format!("`{}`, `{}` and `{}` are removed, with every row in them.", table.name, table.settled(), table.all()),
                                crate::analytics::drop_settling_sql(&table.name),
                                Refresh::Analytics,
                            )),
                        ),
                    ]
                    .spacing(6)
                    .into(),
                ),
                column![
                    text("The server does not give a rule back, so the one in force is not shown here. What you write replaces it.")
                        .size(11)
                        .color(theme::TEXT_FAINT),
                    text("Settle when").size(11).font(theme::MONO).color(theme::TEXT_DIM),
                    text_input("status = 'paid' AND updated_at < now() - interval '1 day'", &page.rule)
                        .on_input(|v| send(Msg::Rule(v)))
                        .on_submit(send(Msg::PreviewRule))
                        .padding([7, 9])
                        .size(13)
                        .font(theme::MONO)
                        .style(theme::input),
                    counted,
                    statement_preview(sql.clone()),
                    row![
                        Space::new().width(Fill),
                        small_button("PREVIEW", sql.is_ok().then_some(send(Msg::PreviewRule))),
                        primary_button("CHANGE THE RULE", sql.is_ok().then_some(send(Msg::ApplyRule))),
                    ]
                    .spacing(8)
                    .align_y(Center),
                ]
                .spacing(8)
                .into(),
            )
        }
    };
    row![
        container(framed("SETTLING TABLES", None, scrollable(list).spacing(8).style(theme::scroller).into())).width(Length::Fixed(360.0)),
        right,
    ]
    .spacing(10)
    .into()
}

// ---------------------------------------------------------------------------
// TRANSFER
// ---------------------------------------------------------------------------

fn transfer<'a>(studio: &'a Studio, snapshot: &'a Snapshot) -> Element<'a, Message> {
    let page = &studio.analytics;
    let form = &page.transfer;
    let native = studio.session.as_ref().is_some_and(|s| s.transport == crate::model::Transport::Native);
    let idle = form.running.is_none();
    let tables: Vec<String> = snapshot.own_tables().map(|r| r.name.clone()).collect();
    let table = page.picked.clone().unwrap_or_default();
    let ready = native && idle && !table.is_empty();

    let mut head = column![
        row![
            text("Table").size(11).font(theme::MONO).color(theme::TEXT_DIM),
            pick_list(tables, page.picked.clone(), |t| send(Msg::Pick(t)))
                .placeholder("pick one")
                .padding([5, 8])
                .text_size(12)
                .width(Length::Fixed(260.0)),
            text("A .crdb file holds a table's rows in compressed columns, with every block checked when it is read.")
                .size(11)
                .color(theme::TEXT_FAINT),
        ]
        .spacing(8)
        .align_y(Center),
    ]
    .spacing(8);
    if !native {
        head = head.push(
            container(text(crate::conn::CRDB_NEEDS_NATIVE).size(12)).padding(8).width(Fill).style(theme::error_box),
        );
    }

    let export = framed(
        "OUT",
        None,
        column![
            text("EXPORT writes the rows and leaves the table as it is.").size(12).color(theme::TEXT_DIM),
            primary_button("EXPORT…", ready.then_some(send(Msg::Export(false)))),
            Space::new().height(6),
            text("DRAIN also deletes the rows it wrote, in the same transaction, once the file is on disk. Rows that arrive meanwhile stay.")
                .size(12)
                .color(theme::TEXT_DIM),
            small_button("DRAIN INTO A FILE…", ready.then_some(send(Msg::Export(true)))),
        ]
        .spacing(8)
        .into(),
    );

    let file: Element<'_, Message> = match &form.file {
        None => super::faint("No file picked."),
        Some(file) => container(
            column![
                text(file.path.display().to_string()).size(12).font(theme::MONO).color(theme::TEXT),
                text(format!(
                    "{} rows in {} row groups · {} · written from `{}`",
                    count(file.info.rows),
                    file.info.groups,
                    bytes(file.bytes),
                    file.info.table
                ))
                .size(11)
                .color(theme::TEXT_DIM),
                text(file.info.columns.iter().map(|(n, t)| format!("{n} {t}")).collect::<Vec<_>>().join(", "))
                    .size(10)
                    .font(theme::MONO)
                    .color(theme::TEXT_FAINT),
            ]
            .spacing(3),
        )
        .padding(8)
        .width(Fill)
        .style(theme::tile)
        .into(),
    };
    let input = |hint: &'static str, value: &'a str, to: fn(String) -> Msg| {
        text_input(hint, value)
            .on_input(move |v| send(to(v)))
            .padding([5, 8])
            .size(12)
            .font(theme::MONO)
            .style(theme::input)
    };
    let import = framed(
        "IN",
        None,
        column![
            row![
                small_button("PICK A FILE…", idle.then_some(send(Msg::PickFile))),
                toggle("once: a file taken before is not taken again", form.once, |v| send(Msg::Once(v))),
            ]
            .spacing(12)
            .align_y(Center),
            file,
            row![
                text("give the column").size(11).color(theme::TEXT_DIM),
                input("none", &form.set_column, Msg::SetColumn),
                text("the value").size(11).color(theme::TEXT_DIM),
                input("now()", &form.set_value, Msg::SetValue),
            ]
            .spacing(6)
            .align_y(Center),
            row![
                text("and publish the rows to the topic").size(11).color(theme::TEXT_DIM),
                input("none", &form.publish_to, Msg::PublishTo),
            ]
            .spacing(6)
            .align_y(Center),
            primary_button(
                if table.is_empty() { "IMPORT".to_string() } else { format!("IMPORT INTO {table}") },
                (ready && form.file.is_some()).then_some(send(Msg::Import)),
            ),
        ]
        .spacing(10)
        .into(),
    );

    let mut body = column![head, row![export, import].spacing(10).height(Length::Fixed(290.0))].spacing(10);
    if let Some(running) = &form.running {
        body = body.push(progress(running));
    }
    let mut log = column![].spacing(4);
    for (failed, said) in &form.log {
        log = log.push(
            text(said.clone()).size(12).font(theme::MONO).color(if *failed { theme::BAD } else { theme::TEXT_DIM }),
        );
    }
    if form.log.is_empty() {
        log = log.push(super::faint("Nothing moved in this session."));
    }
    body.push(framed("DONE", None, scrollable(log).spacing(8).height(Fill).width(Fill).style(theme::scroller).into())).into()
}

fn progress<'a>(running: &crate::analytics::Running) -> Element<'a, Message> {
    let sent = running.progress.bytes();
    let elapsed = running.started.elapsed();
    let rate = sent as f64 / elapsed.as_secs_f64().max(0.001);
    let said = match running.total {
        Some(total) => format!("{} of {}", bytes(sent), bytes(total)),
        None => bytes(sent),
    };
    let mut body = column![
        row![
            text(running.what.clone()).size(12).font(theme::MONO).color(theme::TEXT).width(Fill),
            text(format!("{said} · {}/s · {}", bytes(rate as u64), duration(elapsed)))
                .size(12)
                .font(theme::MONO)
                .color(theme::RUST),
        ]
        .spacing(10),
    ]
    .spacing(6);
    if let Some(total) = running.total.filter(|t| *t > 0) {
        body = body.push(
            iced::widget::progress_bar(0.0..=1.0, (sent as f64 / total as f64).min(1.0) as f32)
                .girth(6)
                .style(|_: &iced::Theme| iced::widget::progress_bar::Style {
                    background: theme::RAISED.into(),
                    bar: theme::RUST.into(),
                    border: iced::Border::default(),
                }),
        );
    }
    container(body).padding(10).width(Fill).style(theme::tile).into()
}

#[cfg(test)]
mod tests {
    use super::percent;

    #[test]
    fn nearly_all_is_not_all() {
        assert_eq!(percent(1.0), "100 %");
        assert_eq!(percent(0.99995), ">99.9 %");
        assert_eq!(percent(0.42), "42 %");
    }
}
