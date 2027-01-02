//! Two panes: every table with its sizes, and everything about the one
//! selected.
//!
//! The list arrives in the server's order and stays in it until a header is
//! clicked. "Which table is the big one" is the question this pane exists to
//! answer and it is one click away now; the third click puts the list back
//! into `SHOW TABLES` order, so the two never silently disagree about what
//! "the first table" means.

use iced::widget::{column, container, row, rule, text};
use iced::{Element, Fill, Length};

use crate::app::{DetailSection, Message, ModalKind, Refresh, Studio};
use crate::model::*;
use crate::theme;

use super::{confirm, framed, section_label, small_button};

/// Below this the two panes do not fit side by side. The sidebar picks the
/// table as well as the list does, so the list is what goes.
const BOTH_FIT: f32 = 1000.0;

pub fn view(studio: &Studio) -> Element<'_, Message> {
    iced::widget::responsive(move |size| {
        if size.width < BOTH_FIT {
            detail(studio, size.width)
        } else {
            let beside = ((size.width - 10.0) * 0.6).min(DETAIL_WIDTH);
            row![
                list(studio, iced::Size::new(size.width - 10.0 - beside - 20.0, size.height - 56.0)),
                container(detail(studio, beside)).width(Length::Fixed(beside)),
            ]
            .spacing(10)
            .height(Fill)
            .into()
        }
    })
    .into()
}

/// Whether `index` is on `column`, alone or among others, or on a path or an
/// expression of it.
fn covers(index: &IndexInfo, column: &str) -> bool {
    use crate::sqllex::{self, Kind};
    let lexed = sqllex::lex(&index.columns);
    lexed.tokens.iter().any(|token| {
        let text = lexed.text(token);
        matches!(token.token.kind, Kind::Word | Kind::Quoted)
            && sqllex::identifier(token.token.kind, text).eq_ignore_ascii_case(column)
    })
}

fn list(studio: &Studio, pane: iced::Size) -> Element<'_, Message> {
    let layout = super::GridLayout::new(studio, "tables");
    let columns = columns();
    let widths = super::fitted_widths(&layout, &columns, super::grid_room(pane, studio.filtered_tables().len()));

    let mut tables = studio.filtered_tables();
    super::sort_rows(&layout, &mut tables, |table, column| match column {
        "storage" => super::SortKey::text(&table.storage),
        "row_slots" => super::SortKey::number(table.row_slots as f64),
        "columns" => super::SortKey::number(table.columns as f64),
        "data" => super::SortKey::number(table.data_bytes as f64),
        "index" => super::SortKey::number(table.index_bytes as f64),
        "total" => super::SortKey::number(table.total_bytes as f64),
        "reclaimable" => super::SortKey::number(table.reclaimable_bytes as f64),
        "primary_key" => super::SortKey::text(&table.primary_key),
        _ => super::SortKey::text(&table.name),
    });

    let mut body = column![].spacing(0);
    for (index, table) in tables.into_iter().enumerate() {
        let active = studio.selected_table.as_deref() == Some(table.name.as_str());
        let line = super::grid_row(
            &widths,
            vec![
                super::grid_cell(table.name.clone(), false, theme::TEXT),
                super::grid_cell(bytes(table.total_bytes), true, theme::TEXT),
                super::grid_cell(
                    bytes(table.reclaimable_bytes),
                    true,
                    if table.reclaimable_bytes > 0 { theme::WARN } else { theme::TEXT_FAINT },
                ),
                super::grid_cell(count(table.row_slots), true, theme::TEXT),
                storage_cell(table),
                super::grid_cell(count(table.columns), true, theme::TEXT_DIM),
                super::grid_cell(bytes(table.data_bytes), true, theme::TEXT),
                super::grid_cell(bytes(table.index_bytes), true, theme::TEXT_DIM),
                super::grid_cell(
                    if table.primary_key.is_empty() {
                        "—".to_string()
                    } else {
                        table.primary_key.clone()
                    },
                    false,
                    theme::TEXT_DIM,
                ),
            ],
        );

        // The whole row is the target: picking a table is what this grid is
        // for, and the name alone is a smaller target than the row someone is
        // already looking at.
        let selectable = iced::widget::button(line)
            .width(Length::Fixed(super::grid_total(&widths)))
            .padding(0)
            .style(theme::tree_item(active))
            .on_press(Message::SelectTable(table.name.clone()));

        body = body.push(if active {
            container(selectable).into()
        } else {
            super::grid_stripe(index, selectable.into())
        });
    }

    framed(
        format!("TABLES · {}", studio.tables.len()),
        Some(small_button("NEW TABLE", Some(Message::OpenModal(ModalKind::CreateTable)))),
        super::grid_frame(
            &layout,
            &widths,
            super::grid_header(&layout, &columns, &widths),
            body.into(),
        ),
    )
}

/// The table list's columns.
///
/// `PRIMARY KEY` is back now that the grid scrolls and every column can be
/// dragged; it was dropped when the list had to fit inside a fixed pane, which
/// is no longer the constraint.
fn columns() -> Vec<super::GridColumn> {
    vec![
        super::GridColumn::new("table", "TABLE", 150.0).flex(110.0),
        super::GridColumn::new("total", "TOTAL", 84.0).right(),
        super::GridColumn::new("reclaimable", "RECLAIMABLE", 104.0).right(),
        super::GridColumn::new("row_slots", "ROW SLOTS", 96.0).right(),
        super::GridColumn::new("storage", "STORAGE", 116.0),
        super::GridColumn::new("columns", "COLS", 60.0).right(),
        super::GridColumn::new("data", "DATA", 92.0).right(),
        super::GridColumn::new("index", "INDEX", 92.0).right(),
        super::GridColumn::new("primary_key", "PRIMARY KEY", 150.0).flex(100.0),
    ]
}

/// What is holding the table, as a badge.
///
/// Coloured by whether the contents survive the server going away, not by which
/// backend it is: a table in memory and a PostgreSQL `UNLOGGED` table are
/// different technologies and the same fact about a restart, which is the thing
/// somebody scanning this list needs to notice. A server that does not report
/// the column gets no badge rather than a wrong one.
fn storage_cell(table: &TableInfo) -> Element<'_, Message> {
    if table.storage.is_empty() {
        return super::grid_cell("—", false, theme::TEXT_FAINT);
    }
    container(super::pill(
        table.storage.to_ascii_uppercase(),
        if table.durable() { theme::TEXT_DIM } else { theme::WARN },
    ))
    .padding([3, 6])
    .into()
}

/// The table pane's width at most. Wide enough that the index grid's drop buttons
/// are on screen without scrolling, which is where they are needed.
const DETAIL_WIDTH: f32 = 700.0;

fn detail(studio: &Studio, width: f32) -> Element<'_, Message> {
    let Some(name) = studio.selected_table.clone() else {
        return container(
            text("Select a table.").size(13).color(theme::TEXT_FAINT),
        )
        .center_y(Fill)
        .center_x(Fill)
        .style(theme::panel)
        .into();
    };

    let layout = super::GridLayout::new(studio, format!("columns:{}", name));
    let mut specs = vec![
        super::GridColumn::new("column", "COLUMN", 160.0).flex(110.0),
        super::GridColumn::new("type", "TYPE", 180.0).flex(100.0),
        super::GridColumn::new("flags", "KEYS AND RULES", 160.0).flex(120.0).unsortable(),
        super::GridColumn::new("actions", "CHANGE", 100.0).unsortable(),
        super::GridColumn::new("default", "DEFAULT", 160.0).flex(80.0),
    ];
    // A column nobody wrote anything in takes the room of the others.
    let commented = !studio.column_comments.is_empty();
    if commented {
        specs.push(super::GridColumn::new("comment", "COMMENT", 240.0).flex(90.0));
    }
    let widths = super::fitted_widths(&layout, &specs, width - 20.0 - super::BAR);

    let partition_key: Vec<&str> = studio
        .partition_key()
        .map(|k| k.split(',').map(str::trim).filter(|k| !k.is_empty()).collect())
        .unwrap_or_default();

    let mut infos: Vec<&ColumnInfo> = studio.columns.iter().collect();
    super::sort_rows(&layout, &mut infos, |info, column| match column {
        "type" => super::SortKey::text(&info.data_type),
        "default" => super::SortKey::text(&info.default),
        "comment" => super::SortKey::text(studio.column_comments.get(&info.name).map(String::as_str).unwrap_or("")),
        _ => super::SortKey::text(&info.name),
    });

    let compressions = crate::app::column_compressions(&studio.table_stats);
    let mut column_rows = column![].spacing(0);
    for (index, info) in infos.into_iter().enumerate() {
        let mut flags = row![].spacing(4);
        if info.primary_key {
            flags = flags.push(super::pill("PK", theme::RUST));
        }
        if info.unique && !info.primary_key {
            flags = flags.push(super::pill("UNQ", theme::TEXT_DIM));
        }
        if !info.nullable {
            flags = flags.push(super::pill("NN", theme::TEXT_FAINT));
        }
        // From the indexes themselves: RasterizedDB's `indexed` is whether the
        // column is in the row filter, which every column is by default.
        if studio.indexes.iter().any(|i| covers(i, &info.name)) {
            flags = flags.push(super::pill("IDX", theme::OK));
        }
        if !info.json_table.is_empty() {
            flags = flags.push(super::pill("JSON", theme::WARN));
        }
        if let Some(at) = partition_key.iter().position(|k| k.eq_ignore_ascii_case(&info.name)) {
            flags = flags.push(super::pill(format!("PART {}", at + 1), theme::RUST));
        }
        if let Some((_, method)) = compressions.iter().find(|(column, _)| column == &info.name) {
            flags = flags.push(super::pill(method.to_ascii_uppercase(), theme::OK));
        }

        let mut cells = vec![
                super::grid_cell(info.name.clone(), false, theme::TEXT),
                super::grid_cell(info.data_type.clone(), false, theme::TEXT_DIM),
                container(flags).padding([3, 6]).into(),
                container(
                    row![
                        iced::widget::button(text("EDIT").size(10).font(theme::MONO))
                            .padding([2, 6])
                            .style(theme::secondary)
                            .on_press(Message::EditColumn(info.name.clone())),
                        iced::widget::button(text("DROP").size(10).font(theme::MONO))
                            .padding([2, 6])
                            .style(theme::destructive)
                            .on_press(confirm(
                                "Drop column",
                                format!(
                                    "This permanently removes column `{}` from `{}`, and its value \
                                     in every row.",
                                    info.name, name
                                ),
                                format!(
                                    "ALTER TABLE {} DROP COLUMN {}",
                                    crate::dialect::quote_ident(&name),
                                    crate::dialect::quote_ident(&info.name)
                                ),
                                Refresh::CurrentTable,
                            )),
                    ]
                    .spacing(4),
                )
                .padding([2, 6])
                .into(),
                super::grid_cell(info.default.clone(), false, theme::TEXT_FAINT),
        ];
        if commented {
            let comment = studio.column_comments.get(&info.name).cloned().unwrap_or_default();
            cells.push(super::grid_cell(comment, false, theme::TEXT_FAINT));
        }
        let line = super::grid_row(&widths, cells);
        column_rows = column_rows.push(super::grid_stripe(
            index,
            container(line)
                .width(Length::Fixed(super::grid_total(&widths)))
                .into(),
        ));
    }
    let columns: Element<'_, Message> = match &studio.columns_error {
        Some(why) => container(text(format!("The columns could not be read: {why}")).size(12).font(theme::MONO))
            .padding(10)
            .width(Fill)
            .style(theme::error_box)
            .into(),
        None => super::grid_frame(
            &layout,
            &widths,
            super::grid_header(&layout, &specs, &widths),
            column_rows.into(),
        ),
    };

    let partitioned = studio.partition_key().is_some();
    // Offered for a partitioned table too: the server applies column and
    // index DDL to every partition (docs/partitioning.md, P8). An older
    // server that still refuses says so in the dialog, which stays open
    // with its answer.
    let mut actions = row![
        small_button("ADD COLUMN", Some(Message::OpenModal(ModalKind::AddColumn))),
        small_button("NEW INDEX", Some(Message::OpenModal(ModalKind::CreateIndex))),
    ]
    .spacing(6);
    if studio.flavor() == crate::model::Flavor::Rasterized {
        actions = actions.push(small_button(
            "HOW IT IS KEPT",
            Some(Message::Analytics(crate::analytics::Msg::Open(name.clone()))),
        ));
        actions = actions.push(small_button("CHECK INDEXES", Some(Message::CheckIndexes)));
        actions = actions.push(small_button("VERIFY", Some(Message::VerifyTable)));
        actions = actions.push(small_button(
            "COMPRESSION",
            Some(Message::OpenModal(ModalKind::RowCompression)),
        ));
        actions = actions.push(small_button(
            "RECOMPRESS",
            Some(confirm(
                "Recompress table",
                format!(
                    "This rewrites every row of `{}` under its current compression settings and \
                     trains a dictionary for each compressed column. It takes a while on a large \
                     table, and the table is locked against writes meanwhile.",
                    name
                ),
                format!("ALTER TABLE {} RECOMPRESS", crate::dialect::quote_ident(&name)),
                Refresh::CurrentTable,
            )),
        ));
    }
    actions = actions.push(small_button("VACUUM", Some(vacuum(&name, false))));
    actions = actions.push(small_button("VACUUM FULL", Some(vacuum(&name, true))));
    actions = actions.push(small_button("BROWSE", Some(Message::SelectTab(crate::app::Tab::Data))));
    let actions = actions
        .push(iced::widget::button(text("DROP TABLE").size(11).font(theme::MONO))
            .padding([5, 10])
            .style(theme::destructive)
            .on_press(confirm(
                "Drop table",
                format!("This permanently removes `{}` and every row in it.", name),
                format!("DROP TABLE {}", crate::dialect::quote_ident(&name)),
                Refresh::Tables,
            )))
        .wrap()
        .vertical_spacing(6);

    let mut body = column![actions].spacing(6);
    if partitioned {
        body = body.push(
            text(format!(
                "Partitioned by hash ({}) · {} partitions, {} with rows. Column and index changes \
                 apply to every partition; the key itself cannot be changed.",
                studio.partition_key().unwrap_or_default(),
                stat(studio, "partitions_declared"),
                stat(studio, "partitions_materialized"),
            ))
            .size(11)
            .color(theme::TEXT_DIM),
        );
    }
    if let Some(parent) = studio.declared_parent(&name) {
        body = body.push(
            text(format!(
                "Partitioned by {} ({}) · {} partitions. The parent holds no rows of its own: \
                 reads, writes and column or index changes reach its partitions.",
                parent.strategy.to_ascii_uppercase(),
                parent.key_columns,
                studio.declared_partitions_of(&name).len(),
            ))
            .size(11)
            .color(theme::TEXT_DIM),
        );
    }
    if let Some(own) = studio.declared_partition(&name) {
        body = body.push(
            row![
                text(format!("Partition of {} · {}", own.parent, own.bound))
                    .size(11)
                    .color(theme::TEXT_DIM),
                small_button("OPEN PARENT", Some(Message::SelectTable(own.parent.clone()))),
            ]
            .spacing(8)
            .align_y(iced::Center),
        );
    }
    body = body.push(
        row![
            text(match &studio.table_comment {
                Some(comment) => comment.clone(),
                None => "No comment.".to_string(),
            })
            .size(11)
            .color(if studio.table_comment.is_some() { theme::TEXT } else { theme::TEXT_FAINT }),
            small_button("COMMENT", Some(Message::OpenModal(ModalKind::TableComment))),
        ]
        .spacing(8)
        .align_y(iced::Center),
    );
    if let Some(note) = amplification_note(&studio.table_stats) {
        body = body.push(text(note).size(11).color(theme::WARN));
    }
    if let Some(line) = compression_line(&studio.table_stats) {
        body = body.push(text(line).size(11).color(theme::TEXT_DIM));
    }
    let body = body
        .push(section_label("COLUMNS"))
        .push(container(columns).height(Length::FillPortion(1)))
        .push(rule::horizontal(1).style(theme::hairline))
        .push(sections(studio, partitioned, &name))
        .push(container(lower(studio, &name)).height(Length::FillPortion(1)));

    framed(name.to_uppercase(), None, body.into())
}

/// The confirmation for `VACUUM`, which says what each form costs: the plain
/// one runs beside readers and writers, `FULL` rewrites the table.
fn vacuum(table: &str, full: bool) -> Message {
    let quoted = crate::dialect::quote_ident(table);
    if full {
        confirm(
            "Rewrite table",
            format!(
                "VACUUM FULL writes `{table}` anew without its dead rows and gives the space back \
                 to the disk. The table is locked while it runs, and both copies are on disk until \
                 it ends."
            ),
            format!("VACUUM FULL {quoted}"),
            Refresh::CurrentTable,
        )
    } else {
        confirm(
            "Vacuum table",
            format!(
                "This makes the space of dead rows in `{table}` usable again. Reads and writes go \
                 on meanwhile."
            ),
            format!("VACUUM {quoted}"),
            Refresh::CurrentTable,
        )
    }
}

/// Slots per live row above which a table is worth pointing out. An update
/// writes a new version and leaves the old slot until vacuum compacts it, so a
/// small table updated in a loop (a heartbeat, a counter) reaches thousands
/// of slots per row while its row count stays at one; every scan still walks
/// each slot.
const AMPLIFIED: f64 = 10.0;

/// A line for a table whose slots far outnumber its live rows, from
/// `SHOW TABLE STATS`' `slots_per_live_row` (RasterizedDB, from the sweep that
/// measures live rows). Nothing before any sweep has measured it ("not
/// measured"), for an empty table, or from a server that does not report it.
fn amplification_note(stats: &[Stat]) -> Option<String> {
    let find = |metric: &str| stats.iter().find(|s| s.metric == metric).map(|s| s.value.trim());
    let ratio: f64 = find("slots_per_live_row")?.parse().ok()?;
    if !(ratio >= AMPLIFIED) {
        return None;
    }
    let live = find("live_rows").and_then(|v| v.parse::<u64>().ok());
    let slots = find("row_slots").and_then(|v| v.parse::<u64>().ok());
    let counts = match (slots, live) {
        (Some(slots), Some(live)) => format!(
            " ({} slots for {} live {})",
            count(slots),
            count(live),
            if live == 1 { "row" } else { "rows" }
        ),
        _ => String::new(),
    };
    Some(format!(
        "{ratio:.0} row slots per live row{counts}: every scan walks the dead versions too. \
         VACUUM FULL compacts the table back toward one slot per row."
    ))
}

/// A line on what a table's compression asks and gets, from `SHOW TABLE
/// STATS` (RasterizedDB reports it only for a table that asked for some):
/// "Compressed: body zstd(9), note zstd · rows zstd(6) · 1,204 values, 88
/// row tails, 12.0 MB stored as 3.1 MB (3.9×) since the table opened".
fn compression_line(stats: &[Stat]) -> Option<String> {
    let find = |metric: &str| stats.iter().find(|s| s.metric == metric).map(|s| s.value.trim());
    let row = find("row_compression")?;
    let columns = crate::app::column_compressions(stats);
    let mut parts = Vec::new();
    if !columns.is_empty() {
        parts.push(
            columns.iter().map(|(column, method)| format!("{column} {method}")).collect::<Vec<_>>().join(", "),
        );
    }
    if row != "none" {
        parts.push(format!("rows {row}"));
    }
    let number = |metric: &str| find(metric).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
    let (values, tails) = (number("compressed_values"), number("compressed_row_tails"));
    let (raw, stored) = (number("compression_raw_bytes"), number("compression_stored_bytes"));
    if values + tails > 0 && stored > 0 {
        parts.push(format!(
            "{} values, {} row tails, {} stored as {} ({:.1}×) since the table opened",
            count(values),
            count(tails),
            bytes(raw),
            bytes(stored),
            raw as f64 / stored as f64
        ));
    } else {
        parts.push("nothing written compressed since the table opened".to_string());
    }
    Some(format!("Compressed: {}", parts.join(" · ")))
}

fn stat<'a>(studio: &'a Studio, metric: &str) -> &'a str {
    studio
        .table_stats
        .iter()
        .find(|s| s.metric == metric)
        .map(|s| s.value.as_str())
        .unwrap_or("?")
}

/// The switch between the lower half's lenses. PARTITIONS is there only for
/// a partitioned table, which is the only kind that has any.
fn sections<'a>(studio: &'a Studio, partitioned: bool, name: &str) -> Element<'a, Message> {
    let mut choices = vec![(DetailSection::Indexes, format!("INDEXES · {}", studio.indexes.len()))];
    if partitioned {
        choices.push((DetailSection::Partitions, format!("PARTITIONS · {}", studio.partitions.len())));
    }
    if studio.declared_parent(name).is_some() {
        choices.push((
            DetailSection::Declared,
            format!("PARTITIONS · {}", studio.declared_partitions_of(name).len()),
        ));
    }
    choices.push((DetailSection::Statistics, "STATISTICS".to_string()));

    let mut strip = row![].spacing(0);
    for (section, label) in choices {
        let active = studio.detail_section == section;
        strip = strip.push(
            iced::widget::button(
                column![
                    text(label).size(10).font(theme::MONO),
                    container(iced::widget::Space::new().height(2)).width(Fill).style(if active {
                        theme::accent_underline
                    } else {
                        theme::no_underline
                    }),
                ]
                .spacing(4),
            )
            .padding([5, 10])
            .style(theme::tab(active))
            .on_press(Message::SelectDetailSection(section)),
        );
    }
    strip.into()
}

fn lower<'a>(studio: &'a Studio, name: &str) -> Element<'a, Message> {
    match studio.detail_section {
        DetailSection::Indexes => indexes(studio, name),
        DetailSection::Partitions => partitions(studio, name),
        DetailSection::Declared => declared(studio, name),
        DetailSection::Statistics => {
            super::metric_grid(studio, format!("stats:{}", name), &studio.table_stats)
        }
    }
}

/// Every index the table has, what kind it is, and how it would go.
///
/// A constraint's index goes with its constraint, so a unique one or the
/// primary key's offers DROP CONSTRAINT rather than DROP INDEX, which both
/// servers refuse for it. Every drop is checked afterwards: a RasterizedDB
/// server before fc3849c answered it with success and kept the index.
fn indexes<'a>(studio: &'a Studio, table: &str) -> Element<'a, Message> {
    let layout = super::GridLayout::new(studio, format!("indexes:{}", table));
    let specs = vec![
        super::GridColumn::new("name", "INDEX", 170.0),
        super::GridColumn::new("kind", "KIND", 76.0),
        super::GridColumn::new("columns", "COLUMNS", 170.0),
        super::GridColumn::new("owner", "OWNED BY", 110.0),
        super::GridColumn::new("action", "CHANGE", 150.0).unsortable(),
    ];
    let widths = super::column_widths(&layout, &specs);

    let mut list: Vec<&IndexInfo> = studio.indexes.iter().collect();
    super::sort_rows(&layout, &mut list, |index, column| match column {
        "kind" => super::SortKey::text(index.kind()),
        "columns" => super::SortKey::text(&index.columns),
        "owner" => super::SortKey::text(owner_label(index.owner)),
        _ => super::SortKey::text(&index.name),
    });

    let mut body = column![].spacing(0);
    for (row_index, index) in list.into_iter().enumerate() {
        let drop = |title: &str, body: String, statement: String| Message::DropIndex {
            title: title.to_string(),
            body,
            statement,
            index: index.name.clone(),
        };
        let action: Element<'_, Message> = match index.owner {
            IndexOwner::Primary => drop_button(
                "DROP PRIMARY KEY",
                drop(
                    "Drop primary key",
                    format!(
                        "This removes the primary key `{}` and its index: `{}` will accept \
                         duplicates and the data browser can edit rows here only while a UNIQUE \
                         NOT NULL column remains.",
                        index.name, index.columns
                    ),
                    crate::dialect::drop_constraint_sql(table, &index.name),
                ),
            ),
            // A `CREATE UNIQUE INDEX` is an index too: `DROP INDEX` drops it,
            // and its uniqueness with it.
            IndexOwner::Declared => drop_button(
                "DROP",
                drop(
                    "Drop index",
                    if index.unique {
                        format!(
                            "This removes the unique index `{}`: `{}` will accept duplicates from now on. \
                             No rows change.",
                            index.name, index.columns
                        )
                    } else {
                        format!(
                            "This removes the index `{}`. Queries it answered scan instead; no rows change.",
                            index.name
                        )
                    },
                    crate::dialect::drop_index_sql(&index.name),
                ),
            ),
            IndexOwner::Unique => drop_button(
                "DROP CONSTRAINT",
                drop(
                    "Drop unique constraint",
                    format!(
                        "This removes the UNIQUE constraint `{}` and its index: `{}` will accept \
                         duplicates from now on.",
                        index.name, index.columns
                    ),
                    crate::dialect::drop_constraint_sql(table, &index.name),
                ),
            ),
        };
        let line = super::grid_row(
            &widths,
            vec![
                super::grid_cell(index.name.clone(), false, theme::TEXT),
                container(super::pill(index.kind().to_ascii_uppercase(), kind_colour(index))).padding([3, 6]).into(),
                super::grid_cell(index.columns.clone(), false, theme::TEXT_DIM),
                super::grid_cell(
                    owner_label(index.owner),
                    false,
                    if index.owner == IndexOwner::Declared { theme::TEXT_FAINT } else { theme::TEXT_DIM },
                ),
                action,
            ],
        );
        body = body.push(super::grid_stripe(
            row_index,
            container(line).width(Length::Fixed(super::grid_total(&widths))).into(),
        ));
    }
    if studio.indexes.is_empty() {
        body = body.push(super::faint("No indexes. NEW INDEX adds one."));
    }

    super::grid_frame(&layout, &widths, super::grid_header(&layout, &specs, &widths), body.into())
}

/// A directory shortened from the front, so the part that tells two disks
/// apart — the end — stays. Wrapped instead, a long path makes every row of
/// the partitions grid three lines tall.
fn path_tail(path: &str, limit: usize) -> String {
    let count = path.chars().count();
    if count <= limit {
        return path.to_string();
    }
    let tail: String = path.chars().skip(count - (limit - 1)).collect();
    format!("…{}", tail)
}

fn owner_label(owner: IndexOwner) -> &'static str {
    match owner {
        IndexOwner::Declared => "CREATE INDEX",
        IndexOwner::Unique => "UNIQUE",
        IndexOwner::Primary => "PRIMARY KEY",
    }
}

fn kind_colour(index: &IndexInfo) -> iced::Color {
    match index.kind() {
        "hash" => theme::WARN,
        "gin" | "path" => theme::OK,
        _ => theme::TEXT_DIM,
    }
}

fn drop_button(label: &'static str, on_press: Message) -> Element<'static, Message> {
    container(
        iced::widget::button(text(label).size(10).font(theme::MONO))
            .padding([2, 8])
            .style(theme::destructive)
            .on_press(on_press),
    )
    .padding([2, 6])
    .into()
}

/// The partitions of a partitioned table: which slice of the hash space each
/// holds, whether it has files yet, and how big it is.
/// A RANGE or LIST parent's partitions: each one's bound, a way to open it,
/// detach it (it stays, as a table of its own) or drop it, and to add one.
fn declared<'a>(studio: &'a Studio, parent: &str) -> Element<'a, Message> {
    let children = studio.declared_partitions_of(parent);
    let mut list = column![
        row![
            small_button("NEW PARTITION", Some(Message::OpenModal(ModalKind::CreatePartition))),
            text("A row goes to the partition whose bound holds its key; a key no bound holds goes to DEFAULT, or is refused (23514).")
                .size(10)
                .color(theme::TEXT_FAINT),
        ]
        .spacing(10)
        .align_y(iced::Center),
    ]
    .spacing(4);
    if children.is_empty() {
        list = list.push(super::faint(
            "No partitions yet: until one is made, every INSERT into the parent is refused.".to_string(),
        ));
    }
    for child in children {
        let p = crate::dialect::quote_ident(parent);
        let c = crate::dialect::quote_ident(&child.partition);
        let line = row![
            iced::widget::button(text(child.partition.clone()).size(12).font(theme::MONO))
                .padding([2, 6])
                .style(iced::widget::button::text)
                .on_press(Message::SelectTable(child.partition.clone()))
                .width(Length::FillPortion(2)),
            text(child.bound.clone())
                .size(11)
                .font(theme::MONO)
                .color(theme::TEXT_DIM)
                .width(Length::FillPortion(4)),
            small_button(
                "DETACH",
                Some(confirm(
                    "Detach partition",
                    format!(
                        "`{}` stops being a partition of `{}`: it keeps its rows as a table of its \
                         own, and the parent no longer reads them or routes rows to it.",
                        child.partition, parent
                    ),
                    format!("ALTER TABLE {} DETACH PARTITION {}", p, c),
                    Refresh::Tables,
                )),
            ),
            iced::widget::button(text("DROP").size(10).font(theme::MONO))
                .padding([2, 6])
                .style(theme::destructive)
                .on_press(confirm(
                    "Drop partition",
                    format!(
                        "This permanently removes `{}` and every row in it — the parent's rows \
                         for {}.",
                        child.partition, child.bound
                    ),
                    format!("DROP TABLE {}", c),
                    Refresh::Tables,
                )),
        ]
        .spacing(6)
        .align_y(iced::Center);
        list = list.push(container(line).padding([2, 6]).width(Fill).style(theme::tile));
    }
    iced::widget::scrollable(list).spacing(8).height(Fill).style(theme::scroller).into()
}

fn partitions<'a>(studio: &'a Studio, table: &str) -> Element<'a, Message> {
    let layout = super::GridLayout::new(studio, format!("partitions:{}", table));
    let specs = vec![
        super::GridColumn::new("pid", "PID", 56.0).right(),
        super::GridColumn::new("state", "STATE", 130.0),
        super::GridColumn::new("rows", "ROW SLOTS", 96.0).right(),
        super::GridColumn::new("size", "SIZE", 92.0).right(),
        super::GridColumn::new("share", "HASH SHARE", 96.0).right(),
        super::GridColumn::new("lo", "FROM", 180.0),
        super::GridColumn::new("location", "LOCATION", 320.0),
    ];
    let widths = super::column_widths(&layout, &specs);

    let mut list: Vec<&PartitionInfo> = studio
        .partitions
        .iter()
        .filter(|p| studio.show_empty_partitions || p.materialized())
        .collect();
    let shown = list.len();
    super::sort_rows(&layout, &mut list, |p, column| match column {
        "state" => super::SortKey::text(&p.state),
        "rows" => super::SortKey::number(p.row_slots as f64),
        "size" => super::SortKey::number(p.total_bytes as f64),
        "share" => super::SortKey::number(p.share().unwrap_or(0.0)),
        "lo" => super::SortKey::text(&p.lo),
        "location" => super::SortKey::text(&p.location),
        _ => super::SortKey::number(p.pid as f64),
    });

    let mut body = column![].spacing(0);
    for (row_index, p) in list.into_iter().enumerate() {
        let dim = if p.materialized() { theme::TEXT } else { theme::TEXT_FAINT };
        let line = super::grid_row(
            &widths,
            vec![
                super::grid_cell(p.pid.to_string(), true, dim),
                container(super::pill(
                    p.state.to_ascii_uppercase(),
                    if p.materialized() { theme::OK } else { theme::TEXT_FAINT },
                ))
                .padding([3, 6])
                .into(),
                super::grid_cell(count(p.row_slots), true, dim),
                super::grid_cell(bytes(p.total_bytes), true, dim),
                super::grid_cell(
                    p.share().map(|s| format!("{:.2}%", s * 100.0)).unwrap_or_else(|| "—".into()),
                    true,
                    theme::TEXT_DIM,
                ),
                super::grid_cell(p.lo.clone(), false, theme::TEXT_FAINT),
                super::grid_cell(
                    if p.location.is_empty() { "—".to_string() } else { path_tail(&p.location, 44) },
                    false,
                    theme::TEXT_FAINT,
                ),
            ],
        );
        body = body.push(super::grid_stripe(
            row_index,
            container(line).width(Length::Fixed(super::grid_total(&widths))).into(),
        ));
    }

    if shown == 0 {
        body = body.push(super::faint(format!(
            "No partition holds rows yet; SHOW ALL lists the {} declared.",
            studio.partitions.len()
        )));
    }

    let toggle = row![
        super::toggle(
            format!("SHOW ALL {} · {} with rows", studio.partitions.len(),
                studio.partitions.iter().filter(|p| p.materialized()).count()),
            studio.show_empty_partitions,
            Message::ShowEmptyPartitions,
        ),
    ];
    column![
        toggle,
        super::grid_frame(&layout, &widths, super::grid_header(&layout, &specs, &widths), body.into()),
    ]
    .spacing(6)
    .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_column_is_indexed_when_an_index_names_it() {
        let on = |columns: &str| IndexInfo {
            name: "i".into(),
            method: "btree".into(),
            columns: columns.into(),
            unique: false,
            owner: IndexOwner::Declared,
            definition: String::new(),
        };
        assert!(covers(&on("status, created_at DESC"), "created_at"));
        assert!(covers(&on("((doc->>'status'))"), "doc"));
        assert!(covers(&on("\"Mixed Case\""), "Mixed Case"));
        assert!(!covers(&on("((doc->>'status'))"), "status"), "a key inside a document is no column");
        assert!(!covers(&on("created_at"), "created"));
    }
    use crate::app::GridSort;

    fn table(name: &str, total: u64, storage: &str, key: &str) -> TableInfo {
        TableInfo {
            name: name.into(),
            storage: storage.into(),
            row_slots: total / 8,
            columns: 4,
            data_bytes: total / 2,
            index_bytes: total / 4,
            total_bytes: total,
            reclaimable_bytes: 0,
            primary_key: key.into(),
            immutable: false,
            indexed: true,
        }
    }

    fn studio_with_tables() -> Studio {
        let (mut studio, _) = Studio::new(None);
        studio.tables = vec![
            table("users", 4096, "file", "id"),
            table("events", 1_048_576, "memory", ""),
            table("audit", 512, "s3", "uuid"),
        ];
        studio.selected_table = Some("users".into());
        studio.columns = vec![ColumnInfo {
            position: 1,
            name: "id".into(),
            data_type: "BIGINT".into(),
            nullable: false,
            unique: true,
            primary_key: true,
            default: String::new(),
            indexed: true,
            json_table: String::new(),
        }];
        studio
    }

    /// Sorting must not lose a row, whichever column it is asked for — a
    /// table list that quietly dropped one is a console reporting a database
    /// that does not exist.
    #[test]
    fn every_column_sorts_and_keeps_every_table() {
        let mut studio = studio_with_tables();
        for column in columns() {
            for descending in [false, true] {
                studio.sort.insert(
                    "tables".to_string(),
                    GridSort { column: column.key.to_string(), descending },
                );
                let layout = super::super::GridLayout::new(&studio, "tables");
                let mut tables = studio.filtered_tables();
                let before = tables.len();
                super::super::sort_rows(&layout, &mut tables, |table, key| match key {
                    "storage" => super::super::SortKey::text(&table.storage),
                    _ => super::super::SortKey::text(&table.name),
                });
                assert_eq!(tables.len(), before, "{} lost a row", column.key);
            }
        }
    }

    /// The question this pane is opened to answer: which table is the big one.
    #[test]
    fn sorting_by_size_puts_the_biggest_table_first() {
        let mut studio = studio_with_tables();
        studio.sort.insert(
            "tables".to_string(),
            GridSort { column: "total".into(), descending: true },
        );
        let layout = super::super::GridLayout::new(&studio, "tables");
        let mut tables = studio.filtered_tables();
        super::super::sort_rows(&layout, &mut tables, |table, _| {
            super::super::SortKey::number(table.total_bytes as f64)
        });
        assert_eq!(tables[0].name, "events");
        assert_eq!(tables[2].name, "audit");
    }

    /// Both panes render with a sort applied. A header declaring nine columns
    /// over rows supplying eight is a runtime fault, and the sorted path is a
    /// path nobody looks at until it is already wrong.
    #[test]
    fn both_panes_render_sorted() {
        let mut studio = studio_with_tables();
        for column in columns() {
            studio.sort.insert(
                "tables".to_string(),
                GridSort { column: column.key.to_string(), descending: true },
            );
            let _ = view(&studio);
        }
        studio.sort.insert(
            "columns:users".to_string(),
            GridSort { column: "type".into(), descending: false },
        );
        let _ = view(&studio);
    }

    /// Every lens of the lower half, and every dialog the pane opens, built
    /// with data in them and each grid sorted by each of its columns.
    #[test]
    fn the_index_and_partition_lenses_render() {
        use crate::app::{DetailSection, Message, ModalKind};
        let mut studio = studio_with_tables();
        studio.table_stats = vec![Stat {
            metric: "partition_key".into(),
            value: "id".into(),
            detail: String::new(),
        }];
        studio.indexes = vec![
            IndexInfo {
                name: "users_pkey".into(),
                method: "btree".into(),
                columns: "id".into(),
                unique: true,
                owner: IndexOwner::Primary,
                definition: String::new(),
            },
            IndexInfo {
                name: "by_doc".into(),
                method: "btree".into(),
                columns: "((doc->>'k'))".into(),
                unique: false,
                owner: IndexOwner::Declared,
                definition: String::new(),
            },
        ];
        studio.partitions = vec![PartitionInfo {
            pid: 0,
            lo: "0x0000000000000000".into(),
            hi: "0x10000000000000000".into(),
            location: String::new(),
            state: "unmaterialized".into(),
            row_slots: 0,
            total_bytes: 0,
        }];
        for (section, show_empty) in [
            (DetailSection::Indexes, false),
            (DetailSection::Partitions, false),
            (DetailSection::Partitions, true),
            (DetailSection::Statistics, false),
        ] {
            studio.detail_section = section;
            studio.show_empty_partitions = show_empty;
            for (scope, keys) in [
                ("indexes:users", &["name", "kind", "columns", "owner"][..]),
                ("partitions:users", &["pid", "state", "rows", "size", "share", "lo", "location"][..]),
            ] {
                for key in keys {
                    studio.sort.insert(scope.into(), GridSort { column: key.to_string(), descending: true });
                    let _ = view(&studio);
                }
            }
        }

        studio.columns.push(ColumnInfo {
            position: 2,
            name: "doc".into(),
            data_type: "JSONB".into(),
            nullable: true,
            unique: false,
            primary_key: false,
            default: String::new(),
            indexed: false,
            json_table: String::new(),
        });
        for kind in [ModalKind::CreateIndex, ModalKind::CreateTable] {
            let _ = studio.update(Message::OpenModal(kind));
            let _ = crate::views::view(&studio);
        }
        for kind in crate::app::IndexKind::ALL {
            let _ = studio.update(Message::OpenModal(ModalKind::CreateIndex));
            let _ = studio.update(Message::IndexForm(crate::app::IndexEdit::Kind(kind)));
            let _ = crate::views::view(&studio);
        }
        let _ = studio.update(Message::OpenModal(ModalKind::CreateTable));
        let _ = studio.update(Message::PartitionForm(crate::app::PartitionEdit::Enabled(true)));
        let _ = studio.update(Message::PartitionForm(crate::app::PartitionEdit::Key(0)));
        let _ = crate::views::view(&studio);
        for strategy in crate::app::PartitionStrategy::ALL {
            let _ = studio.update(Message::PartitionForm(crate::app::PartitionEdit::Strategy(strategy)));
            let _ = crate::views::view(&studio);
        }

        // A RANGE parent: its PARTITIONS lens, the new-partition dialog in
        // both of its forms, and a partition's own pane.
        let row = |partition: &str, bound: &str| DeclaredPartition {
            parent: "users".into(),
            partition: partition.into(),
            strategy: "range".into(),
            key_columns: "id, name".into(),
            bound: bound.into(),
        };
        studio.declared = vec![
            row("", ""),
            row("users_a", "FOR VALUES FROM (1, MINVALUE) TO (100, MINVALUE)"),
            row("users_rest", "DEFAULT"),
        ];
        studio.modal = None;
        studio.detail_section = DetailSection::Declared;
        let _ = view(&studio);
        let _ = studio.update(Message::OpenModal(ModalKind::CreatePartition));
        let _ = studio.update(Message::BoundForm(crate::app::BoundEdit::From(1, "MINVALUE".into())));
        let _ = crate::views::view(&studio);
        let _ = studio.update(Message::BoundForm(crate::app::BoundEdit::Default(true)));
        let _ = crate::views::view(&studio);
        let _ = studio.update(Message::OpenModal(ModalKind::TableComment));
        let _ = crate::views::view(&studio);
        studio.column_comments.insert("name".into(), "shown as is".into());
        let _ = studio.update(Message::EditColumn("name".into()));
        let _ = crate::views::view(&studio);
        studio.modal = None;
        studio.selected_table = Some("users_a".into());
        let _ = view(&studio);
    }

    /// A drop the server answered with success but did not do is reported as
    /// a failure once the list reloads, and one it did do is left alone.
    #[test]
    fn a_drop_the_server_ignored_is_caught() {
        use crate::app::{Message, Refresh, Status};
        use std::time::Duration;
        let key = IndexInfo {
            name: "users_pkey".into(),
            method: "btree".into(),
            columns: "id".into(),
            unique: true,
            owner: IndexOwner::Primary,
            definition: String::new(),
        };
        for kept in [true, false] {
            let mut studio = studio_with_tables();
            let _ = studio.update(Message::DropIndex {
                title: "Drop primary key".into(),
                body: String::new(),
                statement: "ALTER TABLE \"users\" DROP CONSTRAINT \"users_pkey\"".into(),
                index: "users_pkey".into(),
            });
            let _ = studio.update(Message::StatementFinished(
                Refresh::CurrentTable,
                "ALTER TABLE …".into(),
                Duration::ZERO,
                Ok("ALTER TABLE".into()),
            ));
            let reloaded = if kept { vec![key.clone()] } else { Vec::new() };
            let _ = studio.update(Message::IndexesLoaded("users".into(), Ok(reloaded)));
            assert_eq!(
                matches!(studio.status, Status::Failed(_)),
                kept,
                "kept={kept}: {:?}",
                studio.status
            );
            assert!(studio.verify_gone.is_none() && studio.expect_gone.is_none());
        }
    }

    #[test]
    fn a_long_location_keeps_its_end() {
        assert_eq!(path_tail("/mnt/a", 44), "/mnt/a");
        let long = "/tmp/claude-1000/a-very-long-scratch-directory/session/scratchpad/db";
        let short = path_tail(long, 20);
        assert_eq!(short.chars().count(), 20);
        assert!(short.starts_with('…') && short.ends_with("scratchpad/db"), "{short}");
    }

    /// Picking a partition key column makes it NOT NULL, and taking a column
    /// out of the dialog renumbers the key rather than pointing it elsewhere.
    #[test]
    fn the_partition_key_follows_the_column_list() {
        use crate::app::{Message, Modal, ModalKind, PartitionEdit};
        let (mut studio, _) = Studio::new(None);
        let _ = studio.update(Message::OpenModal(ModalKind::CreateTable));
        let _ = studio.update(Message::ModalAddColumn);
        let _ = studio.update(Message::ModalAddColumn);
        let _ = studio.update(Message::PartitionForm(PartitionEdit::Key(2)));
        let _ = studio.update(Message::PartitionForm(PartitionEdit::Key(1)));
        let Some(Modal::CreateTable { columns, partitioning, .. }) = &studio.modal else { panic!() };
        assert_eq!(partitioning.key, [2, 1]);
        assert!(!columns[2].nullable && !columns[1].nullable);

        let _ = studio.update(Message::ModalRemoveColumn(1));
        let Some(Modal::CreateTable { partitioning, .. }) = &studio.modal else { panic!() };
        assert_eq!(partitioning.key, [1], "column 2 moved up to 1; column 1 left the key");

        // A fourth is refused: the hash has three widths.
        let _ = studio.update(Message::ModalAddColumn);
        let _ = studio.update(Message::ModalAddColumn);
        for at in [0, 2, 3] {
            let _ = studio.update(Message::PartitionForm(PartitionEdit::Key(at)));
        }
        let Some(Modal::CreateTable { partitioning, .. }) = &studio.modal else { panic!() };
        assert_eq!(partitioning.key.len(), 3);
    }

    fn stats(pairs: &[(&str, &str)]) -> Vec<Stat> {
        pairs
            .iter()
            .map(|(m, v)| Stat { metric: m.to_string(), value: v.to_string(), detail: String::new() })
            .collect()
    }

    /// The heartbeat table: one live row over thousands of slots is the case
    /// this note exists for, and it names both counts.
    /// A table that asked for compression says what it asked and what it
    /// got; one that did not (no `row_compression` row) says nothing; and the
    /// pane renders with the compressed columns tagged.
    #[test]
    fn compression_is_summarised_and_tagged() {
        let asked = stats(&[
            ("compressed_columns", "body=zstd(9) +dictionary"),
            ("row_compression", "zstd(6)"),
            ("compressed_values", "1204"),
            ("compressed_row_tails", "88"),
            ("compression_raw_bytes", "12000000"),
            ("compression_stored_bytes", "3000000"),
        ]);
        let line = compression_line(&asked).expect("a line");
        assert!(line.starts_with("Compressed: body zstd(9) · rows zstd(6) · "), "{line}");
        assert!(line.contains("(4.0×)"), "{line}");
        let nothing_yet = stats(&[("compressed_columns", "note=zstd"), ("row_compression", "none")]);
        assert_eq!(
            compression_line(&nothing_yet).as_deref(),
            Some("Compressed: note zstd · nothing written compressed since the table opened")
        );
        assert_eq!(compression_line(&stats(&[("live_rows", "5")])), None);

        let mut studio = studio_with_tables();
        studio.table_stats = asked;
        let _ = view(&studio);
    }

    #[test]
    fn an_amplified_table_is_pointed_out_with_its_counts() {
        let note = super::amplification_note(&stats(&[
            ("row_slots", "4753"),
            ("live_rows", "1"),
            ("slots_per_live_row", "4753.0"),
        ]))
        .expect("4753 slots per row is worth a note");
        assert!(note.starts_with("4753 row slots per live row"), "{note}");
        let expected = format!("{} slots for 1 live row)", super::count(4753));
        assert!(note.contains(&expected), "{note}");
    }

    /// No note below the threshold, before a sweep has measured it, for an
    /// empty table, or from a server that does not report the figure.
    #[test]
    fn no_note_without_a_measured_amplification() {
        for value in ["1.0", "9.9", "not measured", "no rows", "no live rows"] {
            assert_eq!(
                super::amplification_note(&stats(&[("slots_per_live_row", value)])),
                None,
                "{value}"
            );
        }
        assert_eq!(super::amplification_note(&stats(&[("row_slots", "50")])), None);
        assert!(super::amplification_note(&stats(&[("slots_per_live_row", "10.0")])).is_some());
    }
}
