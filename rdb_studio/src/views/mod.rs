//! The shell — title bar, sidebar, tabs, status bar — and the pieces every
//! screen shares.
//!
//! The layout is fixed rather than dockable: a console is used the same way
//! every time, and a movable panel is a preference to configure rather than a
//! question answered. What is here is the shape of the work — pick a table on
//! the left, pick a lens across the top, read it in the middle.

pub mod activity;
pub mod analytics;
pub mod backup;
pub mod bench;
pub mod branches;
pub mod broker;
pub mod cell;
pub mod config;
pub mod dashboard;
pub mod connect;
pub mod data;
pub mod functions;
pub mod keys;
#[cfg(feature = "enterprise")]
pub mod ledger_kit;
pub mod overview;
pub mod migrate;
pub mod palette;
pub mod plan;
pub mod query;
pub mod replication;
pub mod roles;
pub mod schema;
pub mod search;
pub mod sessions;
pub mod shards;
pub mod storage;
pub mod tables;

use iced::widget::{
    Space, button, column, container, pick_list, row, rule, scrollable, stack, text, text_input,
};
use iced::{Center, Element, Fill, Length};

use crate::app::{GridSort, Message, Modal, ModalKind, Refresh, Status, Studio, Tab, TabGroup};
use crate::model::*;
use crate::theme;

pub fn view(studio: &Studio) -> Element<'_, Message> {
    let body: Element<'_, Message> = if studio.session.is_none() {
        connect::view(studio)
    } else {
        workspace(studio)
    };

    let screen = column![titlebar(studio), body, statusbar(studio)];

    let screen: Element<'_, Message> = match &studio.modal {
        None => screen.into(),
        Some(modal) => stack![
            screen,
            // The scrim swallows clicks on what is behind it, which is what
            // makes the dialog modal rather than merely on top.
            container(modal_view(modal, studio))
                .style(theme::scrim)
                .width(Fill)
                .height(Fill)
                .center_x(Fill)
                .center_y(Fill),
        ]
        .into(),
    };
    let screen = match studio.palette {
        None => screen,
        Some(_) => stack![screen, palette::view(studio)].into(),
    };

    container(screen).style(theme::root).width(Fill).height(Fill).into()
}

// ---------------------------------------------------------------------------
// Shell
// ---------------------------------------------------------------------------

fn titlebar(studio: &Studio) -> Element<'_, Message> {
    let brand = row![
        text("rdb").size(16).font(theme::MONO).color(theme::RUST),
        text("_studio").size(16).font(theme::MONO).color(theme::TEXT),
    ]
    .align_y(Center);

    let mut bar = row![brand, Space::new().width(20)].align_y(Center).spacing(0);

    if let Some(session) = &studio.session {
        bar = bar.push(
            row![
                pill(session.flavor.label(), theme::RUST),
                text(&session.database).size(13).font(theme::MONO).color(theme::TEXT),
                text("·").size(13).color(theme::TEXT_FAINT),
                text(&session.server).size(13).font(theme::MONO).color(theme::TEXT_DIM),
                if studio.form.user.trim().is_empty() {
                    text("no role").size(13).font(theme::MONO).color(theme::WARN)
                } else {
                    text(format!("as {}", studio.form.user)).size(13).font(theme::MONO).color(theme::TEXT_DIM)
                },
                pill(
                    match session.transport {
                        crate::model::Transport::Native => "NATIVE",
                        crate::model::Transport::Wire => "PG WIRE",
                    },
                    theme::TEXT_DIM,
                ),
                pill(
                    session.link(),
                    if session.link() == "PLAIN" {
                        theme::WARN
                    } else {
                        theme::OK
                    },
                ),
            ]
            .spacing(10)
            .align_y(Center),
        );
        bar = bar.push(Space::new().width(Fill));
        let roomy = studio.window_width >= 1200.0;
        bar = bar.push(
            row![
                small_button(if roomy { "FIND   CTRL+K" } else { "FIND" }, Some(Message::Palette(crate::palette::Msg::Open))),
                small_button(if roomy { "SHORTCUTS   F1" } else { "KEYS" }, Some(Message::OpenModal(ModalKind::Help))),
                small_button(if roomy { "REFRESH ALL" } else { "REFRESH" }, Some(Message::RefreshAll)),
                small_button("DISCONNECT", Some(Message::Disconnect)),
            ]
            .spacing(6),
        );
    } else {
        bar = bar.push(
            text("not connected").size(13).color(theme::TEXT_FAINT),
        );
        bar = bar.push(Space::new().width(Fill));
    }

    container(bar.padding([8, 14]))
        .style(theme::titlebar)
        .width(Fill)
        .into()
}

fn workspace(studio: &Studio) -> Element<'_, Message> {
    let mut content = column![tabs(studio), rule::horizontal(1).style(theme::hairline)];
    if let Some(warning) = &studio.flavor_warning {
        content = content.push(
            container(text(warning.clone()).size(12))
                .padding(8)
                .width(Fill)
                .style(theme::error_box),
        );
    }
    let content = content.push(pane(studio)).width(Fill).height(Fill);

    row![
        sidebar(studio),
        rule::vertical(1).style(theme::hairline),
        content,
    ]
    .height(Fill)
    .into()
}

/// The pages in two levels: what kind of work, then which page of it. One
/// strip of all of them is wider than the window it is in, and a page off its
/// end is a page nobody finds.
fn tabs(studio: &Studio) -> Element<'_, Message> {
    let flavor = studio.flavor();
    let here = studio.tab.group();
    let mut groups = row![].spacing(0).align_y(Center);
    for group in TabGroup::ALL {
        if !Tab::shown(flavor).any(|tab| tab.group() == group) {
            continue;
        }
        let active = group == here;
        groups = groups.push(
            button(text(group.label()).size(11).font(theme::MONO))
                .padding([7, 16])
                .style(theme::tree_item(active))
                .on_press_maybe((!active).then_some(Message::SelectGroup(group))),
        );
    }
    let mut pages = row![].spacing(0);
    for tab in Tab::shown(flavor).filter(|tab| tab.group() == here) {
        let active = studio.tab == tab;
        // The accent underline, rather than a filled tab: it marks the active
        // lens without turning the strip into six coloured blocks.
        let label = column![
            text(tab.label()).size(11).font(theme::MONO),
            container(Space::new().height(2))
                .width(Fill)
                .style(if active { theme::accent_underline } else { theme::no_underline }),
        ]
        .spacing(5)
        .align_x(Center);
        pages = pages.push(
            button(label).padding([8, 16]).style(theme::tab(active)).on_press(Message::SelectTab(tab)),
        );
    }
    // A wheel turned over a narrow window's strip moves it: a horizontal
    // scrollable answers only a sideways wheel.
    let along = |x: f32, y: f32| if y != 0.0 { y } else { x };
    let strip = scrollable(iced::widget::mouse_area(pages).on_scroll(move |delta| {
        Message::ScrollTabs(match delta {
            iced::mouse::ScrollDelta::Lines { x, y } => -along(x, y) * 60.0,
            iced::mouse::ScrollDelta::Pixels { x, y } => -along(x, y),
        })
    }))
    .id(tab_strip_id())
    .direction(scrollable::Direction::Horizontal(
        scrollable::Scrollbar::new().width(4).scroller_width(4).spacing(1),
    ))
    .style(theme::scroller)
    .width(Fill);
    container(column![container(groups).width(Fill).style(theme::header), strip])
        .width(Fill)
        .style(theme::panel_flat)
        .into()
}

/// The page strip, for the wheel to scroll.
pub fn tab_strip_id() -> iced::widget::Id {
    iced::widget::Id::new("tab-strip")
}

fn pane(studio: &Studio) -> Element<'_, Message> {
    let inner = match studio.tab {
        Tab::Dashboard => dashboard::view(studio),
        Tab::Overview => overview::view(studio),
        Tab::Tables => tables::view(studio),
        Tab::Schema => schema::view(studio),
        Tab::Data => data::view(studio),
        Tab::Query => query::view(studio),
        Tab::Activity => activity::view(studio),
        Tab::Bench => bench::view(studio),
        Tab::Backup => backup::view(studio),
        Tab::Storage => storage::view(studio),
        Tab::Branches => branches::view(studio),
        Tab::Broker => broker::view(studio),
        Tab::Replication => replication::view(studio),
        Tab::Shards => shards::view(studio),
        Tab::Migrate => migrate::view(studio),
        Tab::Keys => keys::view(studio),
        Tab::Roles => roles::view(studio),
        Tab::Config => config::view(studio),
        Tab::Analytics => analytics::view(studio),
        Tab::Search => search::view(studio),
        Tab::Functions => functions::view(studio),
        Tab::Sessions => sessions::view(studio),
        #[cfg(feature = "enterprise")]
        Tab::Ledger => rdb_studio_enterprise::view(
            studio.ledger.as_ref(),
            rdb_studio_enterprise::Actions {
                reload: Message::ReloadLedger,
                verify: Message::VerifyLedger,
                audit: Message::LedgerAudit,
                run: Message::LedgerRun,
                input: Message::LedgerInput,
                confirm: ledger_confirm,
                open_table: Message::LedgerOpenTable,
            },
            &ledger_kit::StudioKit { studio },
        ),
    };
    container(inner).width(Fill).height(Fill).padding(12).into()
}

fn sidebar(studio: &Studio) -> Element<'_, Message> {
    let mut tree = column![].spacing(1).width(Fill);

    // Databases first: switching one reconnects, so it is the outermost thing
    // a person picks.
    tree = tree.push(section_label("DATABASES"));
    if studio.databases.is_empty() {
        tree = tree.push(faint("none reported"));
    }
    for database in &studio.databases {
        let label = row![
            text(if database.is_current { "▸" } else { " " })
                .size(11)
                .font(theme::MONO)
                .color(theme::RUST),
            text(&database.name).size(13).font(theme::MONO).width(Fill),
            // This one's tables are listed below: the same number.
            text(count(if database.is_current && !studio.tables.is_empty() {
                studio.tables.len() as u64
            } else {
                database.tables
            }))
            .size(11),
        ]
        .spacing(6)
        .align_y(Center);

        tree = tree.push(
            button(label)
                .width(Fill)
                .padding([4, 8])
                .style(theme::tree_item(database.is_current))
                .on_press(Message::SelectDatabase(database.name.clone())),
        );
    }

    tree = tree.push(Space::new().height(10));
    tree = tree.push(
        row![
            section_label("TABLES"),
            Space::new().width(Fill),
            small_button("+", Some(Message::OpenModal(ModalKind::CreateTable))),
        ]
        .align_y(Center)
        .padding(iced::Padding { right: 8.0, ..iced::Padding::ZERO }),
    );
    tree = tree.push(
        container(
            text_input("filter…", &studio.table_filter)
                .on_input(Message::TableFilter)
                .padding([4, 6])
                .size(12)
                .font(theme::MONO)
                .style(theme::input),
        )
        .padding([4, 8]),
    );

    let filtered = studio.filtered_tables();
    if filtered.is_empty() {
        tree = tree.push(faint(if studio.tables.is_empty() {
            "no tables"
        } else {
            "nothing matches"
        }));
    }

    // Caption the figure once for the whole list rather than per row. Without
    // it the number sits unlabelled beside a table name and reads as a row
    // count, which it is not: `row_slots` counts pointer records, so a table
    // churned by updates shows a figure hundreds of times its live row count
    // until a `VACUUM FULL`. The wording matches the TABLES tab's column header
    // so the two surfaces name the same thing the same way.
    if !filtered.is_empty() {
        tree = tree.push(
            container(
                row![
                    Space::new().width(Fill),
                    text("ROW SLOTS").size(9).font(theme::MONO).color(theme::TEXT_FAINT),
                ]
                .align_y(Center),
            )
            .padding([0, 8]),
        );
    }

    let mut list = column![].spacing(1).width(Fill);
    for table in filtered {
        let active = studio.selected_table.as_deref() == Some(table.name.as_str());
        let label = row![
            text(&table.name).size(13).font(theme::MONO).width(Fill),
            text(count(table.row_slots)).size(11),
        ]
        .spacing(6)
        .align_y(Center);

        list = list.push(
            button(label)
                .width(Fill)
                .padding([4, 8])
                .style(theme::tree_item(active))
                .on_press(Message::PickTable(table.name.clone())),
        );
    }
    tree = tree.push(scrollable(list).spacing(8).height(Fill).style(theme::scroller));

    tree = tree.push(rule::horizontal(1).style(theme::hairline));
    tree = tree.push(
        container(small_button(
            "NEW DATABASE",
            Some(Message::OpenModal(ModalKind::CreateDatabase)),
        ))
        .padding(8),
    );

    container(tree.padding([8, 0]))
        .width(268)
        .height(Fill)
        .style(theme::panel_flat)
        .into()
}

fn statusbar(studio: &Studio) -> Element<'_, Message> {
    let (marker, message, colour) = match &studio.status {
        Status::Idle => ("·", "ready".to_string(), theme::TEXT_FAINT),
        Status::Busy(what) => ("◐", what.clone(), theme::WARN),
        Status::Done(what) => ("✓", what.clone(), theme::OK),
        Status::Failed(what) => ("✗", what.clone(), theme::BAD),
    };

    let bar = row![
        text(marker).size(12).font(theme::MONO).color(colour),
        text(message).size(12).font(theme::MONO).color(colour).width(Fill),
        text(match &studio.selected_table {
            Some(table) => format!("table: {}", table),
            None => String::new(),
        })
        .size(12)
        .font(theme::MONO)
        .color(theme::TEXT_FAINT),
    ]
    .spacing(8)
    .align_y(Center);

    container(bar.padding([5, 12]))
        .style(theme::header)
        .width(Fill)
        .into()
}

// ---------------------------------------------------------------------------
// Modals
// ---------------------------------------------------------------------------

fn help_dialog<'a>() -> Element<'a, Message> {
    let mut list = column![].spacing(14);
    for (place, keys) in crate::shortcuts::LIST {
        let mut group = column![section_label(*place)].spacing(3);
        for (key, does) in *keys {
            group = group.push(
                row![
                    text(*key).size(12).font(theme::MONO).color(theme::RUST).width(Length::Fixed(220.0)),
                    text(*does).size(12).color(theme::TEXT).width(Fill),
                ]
                .padding([0, 8]),
            );
        }
        list = list.push(group);
    }
    column![
        dialog_title("Keyboard"),
        container(scrollable(list).spacing(8).style(theme::scroller)).max_height(520.0),
        row![Space::new().width(Fill), small_button("CLOSE", Some(Message::ModalCancel))],
    ]
    .spacing(12)
    .width(680)
    .into()
}

fn modal_view<'a>(modal: &'a Modal, studio: &'a Studio) -> Element<'a, Message> {
    let flavor = studio.flavor();
    let pending = studio.modal_pending;
    let body: Element<'_, Message> = match modal {
        Modal::Help => help_dialog(),
        Modal::Confirm { title, body, statement, .. } => column![
            dialog_title(title),
            text(body).size(13).width(Fill),
            statement_preview(Ok(crate::dialect::redact_passwords(statement))),
            error_line(&studio.modal_error),
            danger_actions(crate::dialect::statement_verb(statement), pending),
        ]
        .spacing(12)
        .width(560)
        .into(),

        Modal::ConfirmRun { found, statements, forget, .. } => {
            let mut list = column![].spacing(8);
            for danger in found {
                list = list.push(
                    column![
                        text(danger.what.clone()).size(12).color(theme::WARN),
                        text(danger.statement.clone()).size(12).font(theme::MONO).color(theme::TEXT),
                    ]
                    .spacing(2),
                );
            }
            let database = studio.session.as_ref().map_or("", |s| s.database.as_str());
            let said = if *statements == 1 {
                format!("This statement runs on the database {database}.")
            } else {
                format!(
                    "{} of the {statements} statements to be run on the database {database} \
                     drop something or write a whole table.",
                    found.len()
                )
            };
            column![
                dialog_title(if *statements == 1 { "Run this statement?" } else { "Run these statements?" }),
                text(said).size(13).width(Fill),
                container(scrollable(list).spacing(8).style(theme::scroller))
                    .max_height(220.0)
                    .width(Fill)
                    .padding(10)
                    .style(theme::panel_flat),
                toggle("do not ask again in this session", *forget, |v| {
                    Message::ModalToggle(crate::app::ModalField::Forget, v)
                }),
                danger_actions(if *statements == 1 { "RUN".to_string() } else { format!("RUN ALL {statements}") }, false),
            ]
            .spacing(12)
            .width(600)
            .into()
        }

        Modal::ConfirmDrain { table, path } => column![
            dialog_title(format!("Drain {table}")),
            text(format!(
                "Write the rows of {table} to {} and delete them from the table. The file will be the only copy.",
                path.display()
            ))
            .size(13)
            .width(Fill),
            danger_actions("DRAIN AND DELETE".to_string(), false),
        ]
        .spacing(12)
        .width(560)
        .into(),

        // A restore is destructive to its destination and, when the target
        // names a point in the past, to the commits after it — so it gets the
        // destructive button, and the body it was built with rather than a
        // generic "are you sure".
        Modal::ConfirmCsv { table, file, rows, columns, scripts } => column![
            dialog_title(format!("Import into {}", table)),
            text(format!(
                "{} row{} from {}\ninto the column{} {}.",
                crate::model::count(*rows as u64),
                if *rows == 1 { "" } else { "s" },
                file,
                if columns.len() == 1 { "" } else { "s" },
                columns.join(", ")
            ))
            .size(12)
            .font(theme::MONO),
            text(if scripts.len() == 1 {
                "One request: the file goes in whole, or not at all.".to_string()
            } else {
                format!(
                    "{} requests of up to {} rows; each goes in whole or not at all, and a \
                     refused one stops the import with the rows before it kept.",
                    scripts.len(),
                    crate::model::count(
                        (crate::import::ROWS_PER_INSERT * crate::import::INSERTS_PER_SCRIPT) as u64
                    )
                )
            })
            .size(11)
            .color(theme::TEXT_DIM),
            text("An empty unquoted field is NULL; \"\" is the empty string.")
                .size(11)
                .color(theme::TEXT_DIM),
            Space::new().height(4),
            row![
                Space::new().width(Fill),
                button(text("CANCEL").size(12).font(theme::MONO))
                    .padding([7, 14])
                    .style(theme::secondary)
                    .on_press(Message::ModalCancel),
                button(text("IMPORT").size(12).font(theme::MONO))
                    .padding([7, 14])
                    .style(theme::primary)
                    .on_press(Message::ModalSubmit),
            ]
            .spacing(8),
        ]
        .spacing(12)
        .width(600)
        .into(),

        Modal::ConfirmImport { body, .. } => column![
            dialog_title("Import database"),
            container(text(body.clone()).size(12).font(theme::MONO))
                .padding(10)
                .width(Fill)
                .style(theme::error_box),
            Space::new().height(4),
            row![
                Space::new().width(Fill),
                button(text("CANCEL").size(12).font(theme::MONO))
                    .padding([7, 14])
                    .style(theme::secondary)
                    .on_press(Message::ModalCancel),
                button(text("IMPORT").size(12).font(theme::MONO))
                    .padding([7, 14])
                    .style(theme::destructive)
                    .on_press(Message::ModalSubmit),
            ]
            .spacing(8),
        ]
        .spacing(12)
        .width(600)
        .into(),

        Modal::ConfirmRestore { body, .. } => column![
            dialog_title("Restore database"),
            container(text(body.clone()).size(12).font(theme::MONO))
                .padding(10)
                .width(Fill)
                .style(theme::error_box),
            Space::new().height(4),
            row![
                Space::new().width(Fill),
                button(text("CANCEL").size(12).font(theme::MONO))
                    .padding([7, 14])
                    .style(theme::secondary)
                    .on_press(Message::ModalCancel),
                button(text("RESTORE").size(12).font(theme::MONO))
                    .padding([7, 14])
                    .style(theme::destructive)
                    .on_press(Message::ModalSubmit),
            ]
            .spacing(8),
        ]
        .spacing(12)
        .width(600)
        .into(),

        Modal::CreateDatabase { name, error } => column![
            dialog_title("New database"),
            field("Name", name, |v| Message::ModalField(
                crate::app::ModalField::Name,
                v
            )),
            error_line(error),
            dialog_actions("CREATE", pending),
        ]
        .spacing(12)
        .width(420)
        .into(),

        Modal::AddColumn { table, column: col, error } => column![
            dialog_title(format!("Add column to {}", table)),
            field("Name", &col.name, |v| Message::ModalField(
                crate::app::ModalField::Name,
                v
            )),
            type_picker(flavor, col, Message::ModalType, |field, v| Message::ModalField(
                field, v
            )),
            default_field(col, &col.default, |v| Message::ModalField(
                crate::app::ModalField::Default,
                v
            )),
            row![
                toggle("Nullable", col.nullable, |v| Message::ModalToggle(
                    crate::app::ModalField::Nullable,
                    v
                )),
                toggle("Unique", col.unique, |v| Message::ModalToggle(
                    crate::app::ModalField::Unique,
                    v
                )),
            ]
            .spacing(16),
            field("Compression (zstd, zstd(1) to zstd(22); empty for none)", &col.compression, |v| {
                Message::ModalField(crate::app::ModalField::Compression, v)
            }),
            text(format!("Will be written as:  {}", col.data_type()))
                .size(11)
                .font(theme::MONO)
                .color(theme::TEXT_FAINT),
            error_line(error),
            dialog_actions("ADD COLUMN", pending),
        ]
        .spacing(12)
        .width(560)
        .into(),

        Modal::CreateRole { name, password, login, superuser, error } => column![
            dialog_title("New role"),
            field("Name", name, |v| Message::ModalField(crate::app::ModalField::Name, v)),
            secret_field("Password", password, |v| Message::ModalField(
                crate::app::ModalField::Password,
                v
            )),
            row![
                toggle("Can log in", *login, |v| Message::ModalToggle(
                    crate::app::ModalField::Login,
                    v
                )),
                toggle("Superuser", *superuser, |v| Message::ModalToggle(
                    crate::app::ModalField::Superuser,
                    v
                )),
            ]
            .spacing(16),
            text("The password is sent once, kept by the server as a SCRAM verifier, and left \
                  out of this console's history.")
                .size(11)
                .color(theme::TEXT_DIM),
            error_line(error),
            dialog_actions("CREATE ROLE", pending),
        ]
        .spacing(12)
        .width(480)
        .into(),

        Modal::RolePassword { role, password, error } => column![
            dialog_title(format!("Password for {}", role)),
            secret_field("New password", password, |v| Message::ModalField(
                crate::app::ModalField::Password,
                v
            )),
            text("Connections already open keep working; the next login needs the new one.")
                .size(11)
                .color(theme::TEXT_DIM),
            error_line(error),
            dialog_actions("SET PASSWORD", pending),
        ]
        .spacing(12)
        .width(440)
        .into(),

        Modal::EditColumn { table, edit, error } => column![
            dialog_title(format!("Change {}.{}", table, edit.original)),
            field("Name", &edit.name, |v| Message::ModalField(
                crate::app::ModalField::Name,
                v
            )),
            field("Type", &edit.data_type, |v| Message::ModalField(
                crate::app::ModalField::DataType,
                v
            )),
            toggle("Nullable", edit.nullable, |v| Message::ModalToggle(
                crate::app::ModalField::Nullable,
                v
            )),
            field("Compression (zstd, zstd(1) to zstd(22), none; empty is the default)", &edit.compression, |v| {
                Message::ModalField(crate::app::ModalField::Compression, v)
            }),
            field("Comment (empty removes it)", &edit.comment, |v| {
                Message::ModalField(crate::app::ModalField::Comment, v)
            }),
            text(match edit.statements(table) {
                Ok(sql) => format!("Will run:\n{}", sql),
                Err(why) => why,
            })
            .size(11)
            .font(theme::MONO)
            .color(theme::TEXT_FAINT),
            text(
                "A type change rewrites every row, and is refused if a value does not convert. \
                 Setting NOT NULL is refused while a row holds NULL. A compression change \
                 applies to values written from now on; RECOMPRESS rewrites the rest."
            )
            .size(11)
            .color(theme::TEXT_DIM),
            error_line(error),
            dialog_actions("APPLY", pending),
        ]
        .spacing(12)
        .width(560)
        .into(),

        Modal::RowCompression { table, edit, error } => column![
            dialog_title(format!("Row compression of {}", table)),
            text(format!(
                "Now: {}. Row compression stores each row's text, JSON, bytea and array values \
                 together as one zstd frame; per-column compression is set on each column.",
                edit.original
            ))
            .size(11)
            .color(theme::TEXT_DIM),
            field("Row compression (zstd, zstd(1) to zstd(22), or none)", &edit.setting, |v| {
                Message::ModalField(crate::app::ModalField::Compression, v)
            }),
            toggle("Rewrite existing rows now (RECOMPRESS)", edit.recompress, |v| Message::ModalToggle(
                crate::app::ModalField::Recompress,
                v
            )),
            text(match edit.statements(table) {
                Ok(sql) => format!("Will run:\n{}", sql),
                Err(why) => why,
            })
            .size(11)
            .font(theme::MONO)
            .color(theme::TEXT_FAINT),
            text(
                "A new setting applies to rows written from now on. RECOMPRESS rewrites every \
                 row and trains a dictionary, which takes a while on a large table."
            )
            .size(11)
            .color(theme::TEXT_DIM),
            error_line(error),
            dialog_actions("APPLY", pending),
        ]
        .spacing(12)
        .width(560)
        .into(),

        Modal::CreateIndex { table, index, error } => index_dialog(studio, table, index, error),

        Modal::CreatePartition { parent, form, error } => partition_dialog(parent, form, error, pending),

        Modal::Comment { table, body, error } => column![
            dialog_title(format!("Comment on {}", table)),
            field("Comment (empty removes it)", body, |v| {
                Message::ModalField(crate::app::ModalField::Comment, v)
            }),
            text(format!("Will run:  {}", crate::dialect::comment_sql(table, None, body)))
                .size(11)
                .font(theme::MONO)
                .color(theme::TEXT_FAINT),
            error_line(error),
            dialog_actions("SAVE", pending),
        ]
        .spacing(12)
        .width(560)
        .into(),

        Modal::CreateTable { name, columns, partitioning, error } => {
            let options = crate::types::choices(flavor);
            let mut list = column![].spacing(8);
            for (index, col) in columns.iter().enumerate() {
                let mut params = row![].spacing(6).align_y(Center);
                match col.choice.0.params {
                    crate::types::Params::None => {}
                    crate::types::Params::Length(_) => {
                        params = params.push(param_box(crate::types::length_label(col.choice), &col.length, move |v| {
                            Message::ModalColumnField(index, crate::app::ModalField::Length, v)
                        }));
                    }
                    crate::types::Params::PrecisionScale(_, _) => {
                        params = params.push(param_box("precision", &col.precision, move |v| {
                            Message::ModalColumnField(index, crate::app::ModalField::Precision, v)
                        }));
                        params = params.push(param_box("scale", &col.scale, move |v| {
                            Message::ModalColumnField(index, crate::app::ModalField::Scale, v)
                        }));
                    }
                }

                list = list.push(
                    column![
                        row![
                            text_input("name", &col.name)
                                .on_input(move |v| Message::ModalColumnField(
                                    index,
                                    crate::app::ModalField::Name,
                                    v
                                ))
                                .padding([5, 7])
                                .size(12)
                                .font(theme::MONO)
                                .style(theme::input)
                                .width(Length::Fixed(190.0)),
                            pick_list(options.clone(), Some(col.choice), move |choice| {
                                Message::ModalColumnType(index, choice)
                            })
                            .padding([5, 7])
                            .text_size(12)
                            .width(Length::Fixed(200.0)),
                            params,
                            Space::new().width(Fill),
                            toggle("PK", col.primary_key, move |v| Message::ModalColumnToggle(
                                index,
                                crate::app::ModalField::PrimaryKey,
                                v
                            )),
                            toggle("NULL", col.nullable, move |v| Message::ModalColumnToggle(
                                index,
                                crate::app::ModalField::Nullable,
                                v
                            )),
                            toggle("UNQ", col.unique, move |v| Message::ModalColumnToggle(
                                index,
                                crate::app::ModalField::Unique,
                                v
                            )),
                            button(text("×").size(14).font(theme::MONO))
                                .padding([3, 8])
                                .style(theme::secondary)
                                .on_press(Message::ModalRemoveColumn(index)),
                        ]
                        .spacing(6)
                        .align_y(Center),
                        row![
                            text_input("default, e.g.  now()", &col.default)
                                .on_input(move |v| Message::ModalColumnField(index, crate::app::ModalField::Default, v))
                                .padding([4, 7])
                                .size(12)
                                .font(theme::MONO)
                                .style(theme::input)
                                .width(Length::Fixed(190.0)),
                            text(col.choice.0.help).size(10).color(theme::TEXT_FAINT).width(Fill),
                        ]
                        .spacing(6)
                        .align_y(Center),
                    ]
                    .spacing(2),
                );
            }

            column![
                dialog_title("New table"),
                field("Name", name, |v| Message::ModalField(
                    crate::app::ModalField::Name,
                    v
                )),
                section_label("COLUMNS"),
                container(scrollable(list).spacing(8).style(theme::scroller)).max_height(260.0),
                row![
                    small_button("+ COLUMN", Some(Message::ModalAddColumn)),
                    text("Mark several columns PK for a composite primary key.")
                        .size(10)
                        .color(theme::TEXT_FAINT),
                ]
                .spacing(10)
                .align_y(Center),
                partition_section(flavor, studio.columnar, columns, partitioning),
                statement_preview(crate::app::create_table_with(name, columns, partitioning)),
                error_line(error),
                row![
                    small_button("OPEN AS SQL", (!pending).then_some(Message::ModalAsSql)),
                    text("for foreign keys, checks and the rest").size(10).color(theme::TEXT_FAINT),
                    dialog_actions("CREATE TABLE", pending),
                ]
                .spacing(8)
                .align_y(Center),
            ]
            .spacing(12)
            .width(900)
            .into()
        }
    };

    container(container(body).padding(18).style(theme::dialog))
        .center_x(Fill)
        .center_y(Fill)
        .into()
}

fn dialog_title(title: impl Into<String>) -> Element<'static, Message> {
    column![
        text(title.into()).size(15).color(theme::TEXT),
        container(Space::new().height(2)).width(52).style(theme::accent_underline),
    ]
    .spacing(6)
    .into()
}

/// Cancel and confirm. While the statement is with the server the confirm
/// button says so and cannot be pressed again; cancel still works, and closes
/// the dialog without waiting.
fn dialog_actions(confirm: &'static str, pending: bool) -> Element<'static, Message> {
    row![
        Space::new().width(Fill),
        button(text("CANCEL").size(12).font(theme::MONO))
            .padding([7, 14])
            .style(theme::secondary)
            .on_press(Message::ModalCancel),
        button(text(if pending { "RUNNING…" } else { confirm }).size(12).font(theme::MONO))
            .padding([7, 14])
            .style(theme::primary)
            .on_press_maybe((!pending).then_some(Message::ModalSubmit)),
    ]
    .spacing(8)
    .into()
}

/// A choice shown as a button that is lit while chosen — the column pickers
/// of the index and partition key forms, where a pick list would hide what is
/// already chosen. `order` is `Some` while chosen; a place in a key, from 1,
/// is written in front of the label, and 0 lights it without a number.
pub fn chip(label: &str, order: Option<usize>, on_press: Option<Message>) -> Element<'static, Message> {
    let caption = match order {
        Some(n) if n > 0 => format!("{} · {}", n, label),
        _ => label.to_string(),
    };
    button(text(caption).size(11).font(theme::MONO))
        .padding([4, 9])
        .style(theme::choice(order.is_some()))
        .on_press_maybe(on_press)
        .into()
}

/// The partitioning half of the new-table dialog.
///
/// RasterizedDB only. PostgreSQL's `PARTITION BY HASH` creates a parent that
/// holds nothing until each child is created with its modulus and remainder,
/// which is a different act from this one and not what the checkbox would
/// promise.
fn partition_section<'a>(
    flavor: Flavor,
    columnar: Option<bool>,
    columns: &'a [crate::app::NewColumn],
    partitioning: &'a crate::app::Partitioning,
) -> Element<'a, Message> {
    use crate::app::{PartitionEdit, TableLayout};
    if flavor != Flavor::Rasterized {
        return Space::new().height(0).into();
    }
    // How the rows are kept, above how they are spread.
    let mut layouts = row![text("Storage").size(11).color(theme::TEXT_DIM)].spacing(6).align_y(Center);
    for layout in TableLayout::ALL {
        layouts = layouts.push(chip(
            layout.label(),
            (partitioning.layout == layout).then_some(0),
            // Only plain rows on a server that has said it has nothing else.
            (layout == TableLayout::Rows || columnar != Some(false))
                .then_some(Message::PartitionForm(PartitionEdit::Layout(layout))),
        ));
    }
    let layouts = layouts
        .push(
            text(if columnar == Some(false) {
                "This server has no columnar tables: they came with RasterizedDB 1.2.9, as a preview."
            } else {
                partitioning.layout.hint()
            })
            .size(10)
            .color(theme::TEXT_FAINT),
        )
        .wrap()
        .vertical_spacing(6);
    let layouts: Element<'a, Message> = if partitioning.layout == TableLayout::Rows {
        layouts.into()
    } else {
        column![layouts, preview_badge()].spacing(6).into()
    };
    let more: Element<'a, Message> = match partitioning.layout {
        TableLayout::Rows => partition_part(columns, partitioning),
        TableLayout::Columnar | TableLayout::ColumnOnly => Space::new().height(0).into(),
        TableLayout::Analytics => column![
            options_form(&partitioning.options, &crate::analytics::OptionKey::ALL, |key, v| {
                Message::PartitionForm(PartitionEdit::Option(key, v))
            }),
            text("Partitioned by its first TIMESTAMPTZ column that is not null. A blank option is left out.")
                .size(10)
                .color(theme::TEXT_FAINT),
        ]
        .spacing(6)
        .into(),
        TableLayout::Settling => column![
            text("Settle when").size(11).font(theme::MONO).color(theme::TEXT_DIM),
            text_input("status = 'paid' AND updated_at < now() - interval '1 day'", &partitioning.rule)
                .on_input(|v| Message::PartitionForm(PartitionEdit::Rule(v)))
                .padding([6, 8])
                .size(12)
                .font(theme::MONO)
                .style(theme::input),
            text(
                "Rows for which this holds move into <name>_settled, columns alone and final; \
                 <name>_all reads both. The condition may use any column and now()."
            )
            .size(10)
            .color(theme::TEXT_FAINT),
        ]
        .spacing(4)
        .into(),
    };
    column![layouts, more].spacing(8).into()
}

/// An analytics table's options, three to a line, each with what it means.
pub fn options_form<'a>(
    options: &'a crate::analytics::Options,
    keys: &[crate::analytics::OptionKey],
    on_input: impl Fn(crate::analytics::OptionKey, String) -> Message + Copy + 'a,
) -> Element<'a, Message> {
    let mut form = column![].spacing(8);
    for chunk in keys.chunks(3) {
        let mut line = row![].spacing(10);
        for key in chunk {
            let key = *key;
            line = line.push(
                column![
                    text(key.name()).size(11).font(theme::MONO).color(theme::TEXT_DIM),
                    text_input(key.placeholder(), options.get(key))
                        .on_input(move |v| on_input(key, v))
                        .padding([5, 7])
                        .size(12)
                        .font(theme::MONO)
                        .style(theme::input),
                    text(key.help()).size(10).color(theme::TEXT_FAINT),
                ]
                .spacing(3)
                .width(Fill),
            );
        }
        for _ in chunk.len()..3 {
            line = line.push(Space::new().width(Fill));
        }
        form = form.push(line);
    }
    form.into()
}

/// The partitioning itself.
fn partition_part<'a>(columns: &'a [crate::app::NewColumn], partitioning: &'a crate::app::Partitioning) -> Element<'a, Message> {
    use crate::app::{PartitionEdit, PartitionStrategy};
    let enable = toggle("Partition", partitioning.enabled, |v| {
        Message::PartitionForm(PartitionEdit::Enabled(v))
    });
    if !partitioning.enabled {
        return row![
            enable,
            text("spread rows over partitions by a key, so a statement fixing it touches one")
                .size(10)
                .color(theme::TEXT_FAINT),
        ]
        .spacing(10)
        .align_y(Center)
        .into();
    }

    let mut strategies = row![].spacing(6);
    for strategy in PartitionStrategy::ALL {
        strategies = strategies.push(chip(
            strategy.label(),
            (partitioning.strategy == strategy).then_some(0),
            Some(Message::PartitionForm(PartitionEdit::Strategy(strategy))),
        ));
    }
    let mut key = row![].spacing(6).align_y(Center);
    // A LIST key is one column, and picking another replaces it.
    let full = partitioning.strategy != PartitionStrategy::List
        && partitioning.key.len() >= partitioning.strategy.max_key();
    for (at, column) in columns.iter().enumerate() {
        if column.name.trim().is_empty() {
            continue;
        }
        let order = partitioning.key.iter().position(|k| *k == at).map(|p| p + 1);
        let press = (order.is_some() || !full).then_some(Message::PartitionForm(PartitionEdit::Key(at)));
        key = key.push(chip(column.name.trim(), order, press));
    }

    if partitioning.strategy != PartitionStrategy::Hash {
        return column![
            enable,
            strategies,
            row![
                text("KEY").size(10).font(theme::MONO).color(theme::TEXT_DIM).width(Length::Fixed(80.0)),
                scrollable(key).direction(scrollable::Direction::Horizontal(
                    scrollable::Scrollbar::new().width(4).scroller_width(4)
                )),
            ]
            .spacing(6)
            .align_y(Center),
            text(if partitioning.strategy == PartitionStrategy::Range {
                "Named partitions, each a range of the key: up to 32 integer, date or timestamp columns, compared as a row. Made afterwards with NEW PARTITION on the table's pane; dropping one drops its rows at once, which is what retention wants. Every PRIMARY KEY and UNIQUE must contain the key."
            } else {
                "Named partitions, each a list of one column's values (an integer, date, timestamp, text or UUID). Made afterwards with NEW PARTITION on the table's pane. Every PRIMARY KEY and UNIQUE must contain the key."
            })
            .size(10)
            .color(theme::TEXT_FAINT),
        ]
        .spacing(6)
        .into();
    }

    column![
        enable,
        strategies,
        row![
            text("KEY").size(10).font(theme::MONO).color(theme::TEXT_DIM).width(Length::Fixed(80.0)),
            scrollable(key).direction(scrollable::Direction::Horizontal(
                scrollable::Scrollbar::new().width(4).scroller_width(4)
            )),
        ]
        .spacing(6)
        .align_y(Center),
        row![
            text("PARTITIONS").size(10).font(theme::MONO).color(theme::TEXT_DIM).width(Length::Fixed(80.0)),
            text_input("64", &partitioning.count)
                .on_input(|v| Message::PartitionForm(PartitionEdit::Count(v)))
                .padding([4, 6])
                .size(12)
                .font(theme::MONO)
                .style(theme::input)
                .width(Length::Fixed(78.0)),
            text("1 to 2048; blank is the server's default").size(10).color(theme::TEXT_FAINT),
        ]
        .spacing(6)
        .align_y(Center),
        text(
            "Up to three key columns, leading column first: a query fixing only the first still goes to one partition. Key columns are NOT NULL, of an integer, UUID, TEXT or VARCHAR type, and every PRIMARY KEY and UNIQUE must contain all of them. The key cannot be changed after the table is created."
        )
        .size(10)
        .color(theme::TEXT_FAINT),
    ]
    .spacing(6)
    .into()
}

/// A new partition of a RANGE or LIST parent: its name and bound.
fn partition_dialog<'a>(
    parent: &'a str,
    form: &'a crate::app::NewPartition,
    error: &'a Option<String>,
    pending: bool,
) -> Element<'a, Message> {
    use crate::app::{BoundEdit, BoundKind};
    let edit = Message::BoundForm;
    let mut body = column![
        dialog_title(format!("New partition of {}", parent)),
        field("Name", &form.name, move |v| edit(BoundEdit::Name(v))),
        toggle("DEFAULT: every row no other partition takes", form.kind == BoundKind::Default, move |v| {
            edit(BoundEdit::Default(v))
        }),
    ]
    .spacing(12);
    match form.kind {
        BoundKind::Default => {}
        BoundKind::Range => {
            let mut grid = column![
                row![
                    text("KEY").size(10).font(theme::MONO).color(theme::TEXT_DIM).width(Length::Fixed(140.0)),
                    text("FROM (inclusive)").size(10).font(theme::MONO).color(theme::TEXT_DIM).width(Fill),
                    text("TO (exclusive)").size(10).font(theme::MONO).color(theme::TEXT_DIM).width(Fill),
                ]
                .spacing(8),
            ]
            .spacing(4);
            for (at, key) in form.keys.iter().enumerate() {
                grid = grid.push(
                    row![
                        text(key.clone()).size(12).font(theme::MONO).width(Length::Fixed(140.0)),
                        text_input("2026-01-01  or  MINVALUE", &form.from[at])
                            .on_input(move |v| edit(BoundEdit::From(at, v)))
                            .padding([5, 8])
                            .size(12)
                            .font(theme::MONO)
                            .style(theme::input)
                            .width(Fill),
                        text_input("2026-02-01  or  MAXVALUE", &form.to[at])
                            .on_input(move |v| edit(BoundEdit::To(at, v)))
                            .padding([5, 8])
                            .size(12)
                            .font(theme::MONO)
                            .style(theme::input)
                            .width(Fill),
                    ]
                    .spacing(8)
                    .align_y(Center),
                );
            }
            body = body.push(grid).push(
                text("A number is written as it is and anything else quoted, so a date is typed as \
                      2026-01-01. Keys compare as a row: the first column that differs decides.")
                    .size(10)
                    .color(theme::TEXT_FAINT),
            );
        }
        BoundKind::List => {
            body = body.push(field(
                &format!("Values of {}, separated by commas", form.keys.join(", ")),
                &form.values,
                move |v| edit(BoundEdit::Values(v)),
            ));
        }
    }
    let preview = match crate::app::create_partition_sql(parent, form) {
        Ok(sql) => format!("Will be written as:  {}", sql),
        Err(reason) => format!("Not ready: {}", reason),
    };
    body.push(text(preview).size(11).font(theme::MONO).color(theme::TEXT_FAINT))
        .push(error_line(error))
        .push(dialog_actions("CREATE PARTITION", pending))
        .width(640)
        .into()
}

/// The new-index dialog.
fn index_dialog<'a>(
    studio: &'a Studio,
    table: &'a str,
    index: &'a crate::app::NewIndex,
    error: &'a Option<String>,
) -> Element<'a, Message> {
    use crate::app::{IndexEdit, IndexKind, IndexMethod, VectorMetric};
    let edit = Message::IndexForm;
    let documents = studio.document_columns();
    let vectors: Vec<String> = studio.vector_columns().into_iter().map(|(name, _)| name).collect();

    let mut kinds = row![].spacing(6);
    for kind in IndexKind::ALL {
        let usable = match kind {
            IndexKind::Columns => true,
            IndexKind::Document | IndexKind::Path => !documents.is_empty(),
            IndexKind::Vector => !vectors.is_empty(),
        };
        kinds = kinds.push(chip(
            kind.label(),
            (index.kind == kind).then_some(0),
            usable.then_some(edit(IndexEdit::Kind(kind))),
        ));
    }

    let mut form = column![
        dialog_title(format!("New index on {}", table)),
        column![
            text("Name").size(11).font(theme::MONO).color(theme::TEXT_DIM),
            text_input("derived from the table and columns", &index.name)
                .on_input(move |v| edit(IndexEdit::Name(v)))
                .padding([6, 8])
                .size(13)
                .font(theme::MONO)
                .style(theme::input),
        ]
        .spacing(4),
        column![
            text("Over").size(11).font(theme::MONO).color(theme::TEXT_DIM),
            kinds,
        ]
        .spacing(4),
    ]
    .spacing(12);

    match index.kind {
        IndexKind::Columns => {
            let mut picker = row![].spacing(6);
            for column in &studio.columns {
                let order = index.columns.iter().position(|c| *c == column.name).map(|p| p + 1);
                picker = picker.push(chip(&column.name, order, Some(edit(IndexEdit::Column(column.name.clone())))));
            }
            form = form
                .push(
                    column![
                        text("Columns, in key order").size(11).font(theme::MONO).color(theme::TEXT_DIM),
                        scrollable(picker).direction(scrollable::Direction::Horizontal(
                            scrollable::Scrollbar::new().width(4).scroller_width(4)
                        )),
                    ]
                    .spacing(4),
                )
                .push(
                    column![
                        text("Method").size(11).font(theme::MONO).color(theme::TEXT_DIM),
                        row![
                            pick_list(IndexMethod::ALL, Some(index.method), move |m| edit(IndexEdit::Method(m)))
                                .padding([6, 8])
                                .text_size(13)
                                .width(Length::Fixed(160.0)),
                            toggle("Unique", index.unique, move |v| edit(IndexEdit::Unique(v))),
                        ]
                        .spacing(16)
                        .align_y(Center),
                        text(index.method.help()).size(10).color(theme::TEXT_FAINT),
                        text(if index.unique {
                            "A unique index is a UNIQUE constraint: it refuses duplicates, and is removed by dropping the constraint."
                        } else {
                            ""
                        })
                        .size(10)
                        .color(theme::TEXT_FAINT),
                    ]
                    .spacing(4),
                );
        }
        IndexKind::Document | IndexKind::Path => {
            let mut controls = row![
                pick_list(documents.clone(), Some(index.document.clone()).filter(|d| !d.is_empty()), move |d| {
                    edit(IndexEdit::Document(d))
                })
                .placeholder("jsonb column")
                .padding([6, 8])
                .text_size(13)
                .width(Length::Fixed(200.0)),
            ]
            .spacing(10)
            .align_y(Center);
            let help = if index.kind == IndexKind::Document {
                controls = controls.push(toggle("jsonb_path_ops", index.path_ops, move |v| {
                    edit(IndexEdit::PathOps(v))
                }));
                if index.path_ops {
                    "jsonb_path_ops: one item per value with its path; answers @> only, with fewer and more selective entries"
                } else {
                    "jsonb_ops: every key and value; answers @>, ?, ?| and ?&"
                }
            } else {
                controls = controls.push(
                    text_input("status   or   user.id", &index.path)
                        .on_input(move |v| edit(IndexEdit::Path(v)))
                        .padding([6, 8])
                        .size(13)
                        .font(theme::MONO)
                        .style(theme::input)
                        .width(Fill),
                );
                "a B-tree over the field's text (->>): answers =, ranges and LIKE 'prefix%' on that path; a missing field is NULL and matches nothing"
            };
            form = form.push(
                column![
                    text(if index.kind == IndexKind::Document { "Document" } else { "Document and path" })
                        .size(11)
                        .font(theme::MONO)
                        .color(theme::TEXT_DIM),
                    controls,
                    text(help).size(10).color(theme::TEXT_FAINT),
                ]
                .spacing(4),
            );
        }
        // Its controls follow below.
        IndexKind::Vector => {}
    }

    if index.kind == IndexKind::Vector {
        form = form.push(
            column![
                text("Vector column and distance").size(11).font(theme::MONO).color(theme::TEXT_DIM),
                row![
                    pick_list(vectors, Some(index.vector.clone()).filter(|v| !v.is_empty()), move |v| {
                        edit(IndexEdit::Vector(v))
                    })
                    .placeholder("vector column")
                    .padding([6, 8])
                    .text_size(13)
                    .width(Length::Fixed(200.0)),
                    pick_list(VectorMetric::ALL, Some(index.metric), move |m| edit(IndexEdit::Metric(m)))
                        .padding([6, 8])
                        .text_size(13)
                        .width(Length::Fixed(200.0)),
                ]
                .spacing(10)
                .align_y(Center),
                text(index.metric.help()).size(10).color(theme::TEXT_FAINT),
                text("An HNSW graph kept in memory and rebuilt when the table opens; it serves only \
                      its own distance's operator. hnsw.ef_search widens the walk for recall.")
                    .size(10)
                    .color(theme::TEXT_FAINT),
            ]
            .spacing(4),
        );
    }

    let preview = match crate::app::create_index_sql(table, index) {
        Ok(sql) => format!("Will be written as:  {}", sql),
        Err(reason) => format!("Not ready: {}", reason),
    };
    form.push(text(preview).size(11).font(theme::MONO).color(theme::TEXT_FAINT))
        .push(error_line(error))
        .push(dialog_actions("CREATE INDEX", studio.modal_pending))
        .width(640)
        .into()
}

/// The statement a form comes to, or what it still needs.
/// Columnar tables are a preview, said wherever they are offered. What is
/// known about them is in one place, which moves with the server.
pub fn preview_badge<'a>() -> Element<'a, Message> {
    row![
        pill("PREVIEW", theme::WARN),
        text("read docs/columnar-tables.md before keeping data in them").size(10).color(theme::TEXT_DIM),
    ]
    .spacing(6)
    .align_y(Center)
    .into()
}

/// One entry of a [`menu`].
#[derive(Debug, Clone)]
pub struct Entry {
    label: String,
    message: Message,
}

impl PartialEq for Entry {
    fn eq(&self, other: &Self) -> bool {
        self.label == other.label
    }
}

impl std::fmt::Display for Entry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.label)
    }
}

/// Several actions behind one button.
pub fn menu<'a>(label: &'a str, entries: Vec<(&str, Message)>) -> Element<'a, Message> {
    let entries: Vec<Entry> =
        entries.into_iter().map(|(label, message)| Entry { label: label.to_string(), message }).collect();
    iced::widget::pick_list(entries, None::<Entry>, |entry| entry.message)
        .placeholder(label)
        .text_size(11)
        .font(theme::MONO)
        .padding([5, 8])
        .into()
}

pub fn statement_preview(sql: Result<String, String>) -> Element<'static, Message> {
    let (said, colour) = match sql {
        Ok(sql) => (sql, theme::TEXT_DIM),
        Err(why) => (format!("Not ready: {why}"), theme::TEXT_FAINT),
    };
    container(scrollable(text(said).size(11).font(theme::MONO).color(colour).width(Fill)).style(theme::scroller))
        .max_height(120.0)
        .width(Fill)
        .padding(8)
        .style(theme::panel_flat)
        .into()
}

/// CANCEL, and the button that does it, named for what it does.
fn danger_actions(verb: String, pending: bool) -> Element<'static, Message> {
    row![
        Space::new().width(Fill),
        button(text("CANCEL").size(12).font(theme::MONO))
            .padding([7, 14])
            .style(theme::secondary)
            .on_press(Message::ModalCancel),
        button(text(if pending { "RUNNING".to_string() } else { verb }).size(12).font(theme::MONO))
            .padding([7, 14])
            .style(theme::destructive)
            .on_press_maybe((!pending).then_some(Message::ModalSubmit)),
    ]
    .spacing(8)
    .into()
}

fn error_line(error: &Option<String>) -> Element<'_, Message> {
    match error {
        None => Space::new().height(0).into(),
        Some(message) => container(text(message.clone()).size(12).font(theme::MONO))
            .padding(8)
            .width(Fill)
            .style(theme::error_box)
            .into(),
    }
}

// ---------------------------------------------------------------------------
// Shared pieces
// ---------------------------------------------------------------------------

/// A small capsule of coloured text — the flavour, the TLS state, a row's type.
pub fn pill(label: impl Into<String>, colour: iced::Color) -> Element<'static, Message> {
    container(text(label.into()).size(10).font(theme::MONO).color(colour))
        .padding([2, 6])
        .style(move |_: &iced::Theme| container::Style {
            border: iced::Border {
                color: colour,
                width: 1.0,
                radius: iced::border::radius(0),
            },
            ..container::Style::default()
        })
        .into()
}

pub fn section_label(label: impl Into<String>) -> Element<'static, Message> {
    container(
        text(label.into())
            .size(10)
            .font(theme::MONO)
            .color(theme::TEXT_FAINT),
    )
    .padding([6, 8])
    .into()
}

/// A server-wide page to a login that reaches its own database only.
pub fn restricted() -> Element<'static, Message> {
    container(
        column![
            text("Not for this login").size(15).color(theme::TEXT),
            container(Space::new().height(2)).width(72).style(theme::accent_underline),
            text(crate::dialect::RESTRICTED_BODY).size(12).color(theme::TEXT_DIM),
        ]
        .spacing(10)
        .max_width(720),
    )
    .center_x(Fill)
    .center_y(Fill)
    .into()
}

pub fn faint(message: impl Into<String>) -> Element<'static, Message> {
    container(text(message.into()).size(12).color(theme::TEXT_FAINT))
        .padding([4, 10])
        .into()
}

pub fn small_button(label: impl Into<String>, on_press: Option<Message>) -> Element<'static, Message> {
    let label = text(label.into()).size(11).font(theme::MONO).wrapping(iced::widget::text::Wrapping::None);
    let mut widget = button(label).padding([5, 10]).style(theme::secondary);
    if let Some(message) = on_press {
        widget = widget.on_press(message);
    }
    widget.into()
}

pub fn primary_button(label: impl Into<String>, on_press: Option<Message>) -> Element<'static, Message> {
    let mut widget = button(text(label.into()).size(12).font(theme::MONO))
        .padding([8, 16])
        .style(theme::primary);
    if let Some(message) = on_press {
        widget = widget.on_press(message);
    }
    widget.into()
}

pub fn field<'a>(
    label: impl Into<String>,
    value: &str,
    on_input: impl Fn(String) -> Message + 'a,
) -> Element<'a, Message> {
    column![
        text(label.into()).size(11).font(theme::MONO).color(theme::TEXT_DIM),
        text_input("", value)
            .on_input(on_input)
            .padding([6, 8])
            .size(13)
            .font(theme::MONO)
            .style(theme::input),
    ]
    .spacing(4)
    .into()
}

/// [`field`], with what is typed hidden.
pub fn secret_field<'a>(
    label: impl Into<String>,
    value: &str,
    on_input: impl Fn(String) -> Message + 'a,
) -> Element<'a, Message> {
    column![
        text(label.into()).size(11).font(theme::MONO).color(theme::TEXT_DIM),
        text_input("", value)
            .on_input(on_input)
            .secure(true)
            .padding([6, 8])
            .size(13)
            .font(theme::MONO)
            .style(theme::input),
    ]
    .spacing(4)
    .into()
}

pub fn toggle<'a>(
    label: impl Into<String>,
    value: bool,
    on_toggle: impl Fn(bool) -> Message + 'a,
) -> Element<'a, Message> {
    iced::widget::checkbox(value)
        .label(label.into())
        .on_toggle(on_toggle)
        .size(14)
        .text_size(12)
        .spacing(6)
        .into()
}

/// The `DEFAULT` box, with one-click suggestions for the chosen type.
fn default_field<'a>(
    column: &'a crate::app::NewColumn,
    value: &'a str,
    on_input: impl Fn(String) -> Message + Copy + 'a,
) -> Element<'a, Message> {
    let mut suggestions = row![].spacing(4).align_y(Center);
    for entry in crate::types::defaults_for(column.choice) {
        suggestions = suggestions.push(
            button(text(entry.label).size(10).font(theme::MONO))
                .padding([3, 7])
                .style(theme::secondary)
                .on_press(on_input(entry.expression.to_string())),
        );
    }

    column![
        text("Default").size(11).font(theme::MONO).color(theme::TEXT_DIM),
        text_input("", value)
            .on_input(on_input)
            .padding([6, 8])
            .size(13)
            .font(theme::MONO)
            .style(theme::input),
        suggestions,
        text(crate::types::DEFAULT_HELP).size(10).color(theme::TEXT_FAINT),
    ]
    .spacing(4)
    .into()
}

/// A type picker, the parameter boxes the chosen type actually takes, and the
/// note that says what the server will really store.
fn type_picker<'a>(
    flavor: Flavor,
    column: &'a crate::app::NewColumn,
    on_type: impl Fn(crate::types::Choice) -> Message + 'a,
    on_param: impl Fn(crate::app::ModalField, String) -> Message + Copy + 'a,
) -> Element<'a, Message> {
    let mut controls = row![
        pick_list(crate::types::choices(flavor), Some(column.choice), on_type)
            .padding([6, 8])
            .text_size(13)
            .width(Length::Fixed(230.0)),
    ]
    .spacing(6)
    .align_y(Center);

    match column.choice.0.params {
        crate::types::Params::None => {}
        crate::types::Params::Length(_) => {
            controls = controls.push(param_box(crate::types::length_label(column.choice), &column.length, move |v| {
                on_param(crate::app::ModalField::Length, v)
            }));
        }
        crate::types::Params::PrecisionScale(_, _) => {
            controls = controls.push(param_box("precision", &column.precision, move |v| {
                on_param(crate::app::ModalField::Precision, v)
            }));
            controls = controls.push(param_box("scale", &column.scale, move |v| {
                on_param(crate::app::ModalField::Scale, v)
            }));
        }
    }

    column![
        text("Type").size(11).font(theme::MONO).color(theme::TEXT_DIM),
        controls,
        text(column.choice.0.help).size(10).color(theme::TEXT_FAINT),
    ]
    .spacing(4)
    .into()
}

/// One numeric parameter of a type.
fn param_box<'a>(
    label: &'a str,
    value: &'a str,
    on_input: impl Fn(String) -> Message + 'a,
) -> Element<'a, Message> {
    column![
        text(label).size(9).font(theme::MONO).color(theme::TEXT_FAINT),
        text_input("", value)
            .on_input(on_input)
            .padding([4, 6])
            .size(12)
            .font(theme::MONO)
            .style(theme::input)
            .width(Length::Fixed(78.0)),
    ]
    .spacing(2)
    .into()
}

/// A panel with a title strip, which is what every screen is built from.
pub fn framed<'a>(
    title: impl Into<String>,
    trailing: Option<Element<'a, Message>>,
    body: Element<'a, Message>,
) -> Element<'a, Message> {
    let mut strip = row![
        text(title.into()).size(11).font(theme::MONO).color(theme::TEXT_DIM),
        Space::new().width(Fill),
    ]
    .spacing(6)
    .align_y(Center);
    if let Some(trailing) = trailing {
        strip = strip.push(trailing);
    }

    container(
        column![
            container(strip.padding([6, 10])).width(Fill).style(theme::header),
            container(body).width(Fill).height(Fill).padding(10),
        ]
        .height(Fill),
    )
    .style(theme::panel)
    .width(Fill)
    .height(Fill)
    .into()
}

/// One figure with its name under it, and the accent rule that ties the row of
/// them together.
pub fn tile(label: impl Into<String>, value: String, note: Option<String>) -> Element<'static, Message> {
    tile_of(label, value, note, Length::Shrink)
}

/// [`tile`], with its note in a space of `note_height`: the tiles of a row are
/// as tall as each other whichever of their notes wrap.
pub fn tile_of(
    label: impl Into<String>,
    value: String,
    note: Option<String>,
    note_height: impl Into<Length>,
) -> Element<'static, Message> {
    let mut inner = column![
        text(value).size(21).font(theme::MONO).color(theme::TEXT),
        text(label.into()).size(10).font(theme::MONO).color(theme::TEXT_DIM),
    ]
    .spacing(3);
    let note_height = note_height.into();
    if note.is_some() || note_height != Length::Shrink {
        let note = text(note.unwrap_or_default()).size(10).color(theme::TEXT_FAINT);
        inner = inner.push(container(note).height(note_height).clip(true));
    }

    container(
        column![
            container(Space::new().height(2)).width(28).style(theme::accent_underline),
            inner,
        ]
        .spacing(7),
    )
    .padding([10, 12])
    .width(Fill)
    .style(theme::tile)
    .into()
}

/// Renders a value the way the metric's name says it should be read.
pub fn format_metric(metric: &str, value: &str) -> String {
    if let Ok(number) = value.trim().parse::<u64>() {
        if is_byte_metric(metric) {
            return bytes(number);
        }
        return count(number);
    }
    value.to_string()
}

// ---------------------------------------------------------------------------
// Grids
// ---------------------------------------------------------------------------
//
// Every table-shaped thing in the console is built from these four pieces:
// `column_widths` resolves the widths, `grid_header` draws the header and the
// drag handles, `grid_row` lays a row out against the same widths, and
// `grid_frame` wraps the result in the scrolling and drag plumbing.
//
// They are separate rather than one `grid(columns, rows)` call because the
// screens genuinely differ: the table list makes each row a button, the backup
// catalogue puts an action in the last cell, and a replication peer that is
// down grows a second line for its error. A single rigid signature would have
// grown an option for each. What has to be shared is the *alignment* — a header
// and its body computing widths separately is a bug waiting for the first
// column somebody drags — and that is what these four guarantee.

/// The gap between two columns, which is also the width of the drag handle.
pub const GRIP: f32 = 5.0;

/// What the data browser's grid scope starts with. Sorting that grid goes back
/// to the server rather than rearranging the page in hand, and this is how
/// [`crate::app::Studio::update`] recognises it.
pub const DATA_SCOPE: &str = "data:";

/// The scope every result set on the query screen is laid out under. Shared, so
/// that running the same statement again keeps the widths and the sort.
pub const QUERY_SCOPE: &str = "query";

/// One column of a grid.
pub struct GridColumn {
    /// Stable identity for the remembered width. Not the header text: a header
    /// that gets reworded should not silently lose the width someone set.
    ///
    /// A `Cow` because most grids know their columns at compile time and should
    /// allocate nothing for them, while a result set's come from the server.
    /// This used to be `&'static str`, which meant `Box::leak` for the result
    /// set — in a function the runtime calls on every redraw. Measured at
    /// 0.47 KiB per frame, or about 100 MB an hour with the window open.
    pub key: std::borrow::Cow<'static, str>,
    pub header: String,
    /// Width before anybody drags it.
    pub width: f32,
    pub right: bool,
    /// Whether clicking the header sorts by this column. False for the ones
    /// that hold a button or a row of badges rather than a value — there is no
    /// order to put `RESTORE…` in, and a header that responds to a click by
    /// doing nothing is worse than one that does not respond.
    pub sortable: bool,
    /// How narrow [`fitted_widths`] may make it so that the grid fits its
    /// pane. `None` for a column that is as wide as its figures.
    pub least: Option<f32>,
}

impl GridColumn {
    pub fn new(
        key: impl Into<std::borrow::Cow<'static, str>>,
        header: impl Into<String>,
        width: f32,
    ) -> Self {
        Self { key: key.into(), header: header.into(), width, right: false, sortable: true, least: None }
    }

    /// A column of figures, which reads down the page only when right-aligned.
    pub fn right(mut self) -> Self {
        self.right = true;
        self
    }

    /// A column holding a control or a row of badges rather than a value, which
    /// nothing can meaningfully be ordered by.
    pub fn unsortable(mut self) -> Self {
        self.sortable = false;
        self
    }

    /// A column that gives way when the pane is narrow, down to `least`, and
    /// takes what is left when it is wide.
    pub fn flex(mut self, least: f32) -> Self {
        self.least = Some(least);
        self
    }
}

/// Where a grid's widths are stored, and whether a drag is in progress.
pub struct GridLayout<'a> {
    pub widths: &'a std::collections::HashMap<String, f32>,
    /// What the widths are remembered against. Two grids that both have a
    /// `name` column should not share its width, so this is per screen — and
    /// per table, where the columns are the table's own.
    pub scope: String,
    /// Whether a drag is in progress. The outer listener is attached **only**
    /// then: `on_move` fires on every mouse movement over the area, and a
    /// message per pixel of cursor travel over a grid nobody is resizing is a
    /// redraw per pixel.
    pub resizing: bool,
    /// Where the grid is scrolled to and how tall its window is, for deciding
    /// which rows are worth building. `None` renders from the top, which is
    /// what the first frame — before any scroll has been reported — shows
    /// anyway.
    pub viewport: Option<(f32, f32)>,
    /// Emitted as the grid scrolls, when it is virtualised.
    pub on_scroll: Option<fn(iced::widget::scrollable::Viewport) -> Message>,
    /// Which column this grid is sorted by, if the user has picked one.
    pub sort: Option<&'a GridSort>,
    /// Whether the *server* applied that sort. Set by the data browser, which
    /// holds one page of a table: re-sorting the page here would rearrange the
    /// hundred rows that happened to arrive under a heading claiming to order
    /// the whole table. The header still shows the arrow; the rows are simply
    /// left in the order they came in.
    pub sorted_by_server: bool,
    /// The order, widths and kinds of a result set, worked out beforehand and
    /// kept: a walk over every row is too much for every redraw.
    pub shown: Option<std::rc::Rc<crate::workbench::Shown>>,
}

impl<'a> GridLayout<'a> {
    pub fn new(studio: &'a Studio, scope: impl Into<String>) -> Self {
        let scope = scope.into();
        Self {
            widths: &studio.column_widths,
            sort: studio.sort.get(&scope),
            scope,
            resizing: studio.resizing.is_some(),
            viewport: None,
            on_scroll: None,
            sorted_by_server: false,
            shown: None,
        }
    }

    /// Lays the grid out as `shown` says rather than working it out again.
    pub fn shown(mut self, shown: std::rc::Rc<crate::workbench::Shown>) -> Self {
        self.shown = Some(shown);
        self
    }

    /// The rows already arrived in the sorted order; the grid should show the
    /// arrow but not reorder anything. See [`GridLayout::sorted_by_server`].
    pub fn sorted_by_server(mut self) -> Self {
        self.sorted_by_server = true;
        self
    }

    /// The column this grid is sorted by, and which way, when the grid is the
    /// one doing the sorting.
    pub(super) fn client_sort(&self) -> Option<&GridSort> {
        self.sort.filter(|_| !self.sorted_by_server)
    }

    /// Turns on row virtualisation, tracking the scroll position through
    /// `on_scroll`.
    pub fn virtualised(
        mut self,
        viewport: Option<(f32, f32)>,
        on_scroll: fn(iced::widget::scrollable::Viewport) -> Message,
    ) -> Self {
        self.viewport = viewport;
        self.on_scroll = Some(on_scroll);
        self
    }
}

/// The key a column's width is remembered under.
pub fn width_key(scope: &str, column: &str) -> String {
    format!("{}\u{1}{}", scope, column)
}

/// The width a column takes when nobody has dragged it.
///
/// Estimated from the widest value on the page rather than measured, so a
/// hundred-column result lays out immediately. The floor is deliberately
/// generous: a column narrower than about fifteen characters truncates most
/// real values, and a grid of ellipses is a grid you have to widen before you
/// can read it.
pub fn default_width(header: &str, widest_value: usize) -> f32 {
    let characters = widest_value.max(header.len());
    (characters as f32 * 7.6 + 26.0).clamp(120.0, 560.0)
}

/// [`default_width`] for the only column of a result, which may be wider.
pub fn default_width_alone(header: &str, widest_value: usize) -> f32 {
    let characters = widest_value.max(header.len());
    (characters as f32 * 7.6 + 26.0).clamp(120.0, 1400.0)
}

/// The widths to lay a grid out at: what the user dragged to, or the default.
pub fn column_widths(layout: &GridLayout<'_>, columns: &[GridColumn]) -> Vec<f32> {
    columns
        .iter()
        .map(|column| {
            layout
                .widths
                .get(&width_key(&layout.scope, &column.key))
                .copied()
                .unwrap_or(column.width)
        })
        .collect()
}

/// What [`grid_frame`]'s bar covers of the last column, or of the last row.
pub const BAR: f32 = 10.0;

/// The width a grid of `rows` has for its columns in a pane of `size`.
pub fn grid_room(size: iced::Size, rows: usize) -> f32 {
    let scrolls = rows as f32 * ROW_HEIGHT + 25.0 > size.height;
    size.width - if scrolls { BAR } else { 0.0 }
}

/// [`column_widths`], fitted to `room`: the flexible columns shrink until the
/// grid fits, and the widest of them takes what is left over.
///
/// When not all of them fit, as many as do fill the pane and the rest start
/// past its edge, so that no column is cut in half. A width somebody dragged
/// is theirs and is kept.
pub fn fitted_widths(layout: &GridLayout<'_>, columns: &[GridColumn], room: f32) -> Vec<f32> {
    let mut widths = column_widths(layout, columns);
    let least: Vec<f32> = columns
        .iter()
        .zip(&widths)
        .map(|(column, width)| {
            let dragged = layout.widths.contains_key(&width_key(&layout.scope, &column.key));
            column.least.filter(|_| !dragged).map_or(*width, |least| least.min(*width))
        })
        .collect();
    let mut needed = 0.0;
    let shown = least
        .iter()
        .take_while(|width| {
            needed += **width + GRIP;
            needed <= room
        })
        .count();
    let flexible = |at: &usize| {
        columns[*at].least.is_some() && !layout.widths.contains_key(&width_key(&layout.scope, &columns[*at].key))
    };
    let spare = room - grid_total(&widths[..shown]);
    if spare < 0.0 {
        let give: f32 = (0..shown).map(|at| widths[at] - least[at]).sum();
        for at in 0..shown {
            widths[at] += spare * (widths[at] - least[at]) / give;
        }
    } else if let Some(widest) = (0..shown).filter(flexible).max_by(|a, b| widths[*a].total_cmp(&widths[*b])) {
        widths[widest] += spare;
    }
    widths
}

/// How wide the whole grid is, handles included.
pub fn grid_total(widths: &[f32]) -> f32 {
    widths.iter().sum::<f32>() + GRIP * widths.len() as f32
}

// --- sorting
//
// Every grid here is sorted the same way and by the same rule: the view hands
// back one [`SortKey`] per row for whichever column was clicked, and the order
// is worked out from those. The alternative — sorting the *rendered* cells —
// looks simpler and is wrong: the cells hold `1.2 GiB` and `900 MiB`, and
// ordering those as text puts the gigabyte first.

/// One row's value in the column being sorted by, reduced to something two
/// rows can be ordered by.
#[derive(Debug, Clone, PartialEq)]
pub enum SortKey {
    /// No value: a NULL, a blank, a dash. Sorted last in both directions,
    /// because "missing" has no place in an order and rows with nothing in the
    /// column are not what somebody sorting by it is looking for.
    Empty,
    Number(f64),
    Text(String),
}

impl SortKey {
    /// A string value, empty ones counting as missing.
    pub fn text(value: impl AsRef<str>) -> Self {
        let value = value.as_ref().trim();
        if value.is_empty() || value == "—" {
            SortKey::Empty
        } else {
            SortKey::Text(value.to_ascii_lowercase())
        }
    }

    /// A figure the view already holds as a number, so it orders by magnitude
    /// rather than by however it was formatted.
    pub fn number(value: impl Into<f64>) -> Self {
        SortKey::Number(value.into())
    }

    /// A cell of a result set, whose type nothing here knows: a value that
    /// parses as a number is ordered as one, so an `id` column does not run
    /// 1, 10, 100, 2.
    pub fn cell(value: Option<&str>) -> Self {
        match value {
            None => SortKey::Empty,
            Some(value) => match value.trim().parse::<f64>() {
                Ok(number) if number.is_finite() => SortKey::Number(number),
                _ => SortKey::text(value),
            },
        }
    }
}

fn compare(a: &SortKey, b: &SortKey, descending: bool) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (a, b) {
        (SortKey::Empty, SortKey::Empty) => Ordering::Equal,
        (SortKey::Empty, _) => Ordering::Greater,
        (_, SortKey::Empty) => Ordering::Less,
        _ => {
            let ordering = match (a, b) {
                (SortKey::Number(a), SortKey::Number(b)) => {
                    // `total_cmp` rather than `partial_cmp`: a NaN would
                    // otherwise make the comparator inconsistent, which is a
                    // panic in `sort_by` and not merely a wrong order.
                    a.total_cmp(b)
                }
                (SortKey::Text(a), SortKey::Text(b)) => a.cmp(b),
                // Mixed types in one column: numbers first, so a column of
                // figures with an odd label in it still reads as figures.
                (SortKey::Number(_), SortKey::Text(_)) => Ordering::Less,
                (SortKey::Text(_), SortKey::Number(_)) => Ordering::Greater,
                _ => Ordering::Equal,
            };
            if descending { ordering.reverse() } else { ordering }
        }
    }
}

/// Reorders a view's rows to the grid's current sort, if it has one.
///
/// The key function is called once per row rather than once per comparison —
/// it usually allocates, and a comparison-time key on a five-thousand-row grid
/// is sixty thousand allocations per redraw.
///
/// The sort is stable, so rows the column does not tell apart stay in the order
/// the server returned them.
pub fn sort_rows<T>(
    layout: &GridLayout<'_>,
    rows: &mut Vec<T>,
    key: impl Fn(&T, &str) -> SortKey,
) {
    let Some(sort) = layout.client_sort() else { return };
    let mut decorated: Vec<(SortKey, T)> =
        rows.drain(..).map(|row| (key(&row, &sort.column), row)).collect();
    decorated.sort_by(|(a, _), (b, _)| compare(a, b, sort.descending));
    rows.extend(decorated.into_iter().map(|(_, row)| row));
}

/// The order a result set's rows should be shown in, as indices into it.
///
/// `None` when the grid is unsorted, which lets the caller skip building the
/// vector at all — the common case, and the one on the largest grids.
pub fn sorted_order(layout: &GridLayout<'_>, grid: &Grid) -> Option<Vec<usize>> {
    order_by(layout.client_sort(), grid)
}

pub(crate) fn order_by(sort: Option<&GridSort>, grid: &Grid) -> Option<Vec<usize>> {
    let sort = sort?;
    let column = grid.columns.iter().position(|name| *name == sort.column)?;

    let mut decorated: Vec<(SortKey, usize)> = (0..grid.rows.len())
        .map(|index| {
            let value = grid.rows[index].get(column).and_then(Option::as_deref);
            (SortKey::cell(value), index)
        })
        .collect();
    decorated.sort_by(|(a, _), (b, _)| compare(a, b, sort.descending));
    Some(decorated.into_iter().map(|(_, index)| index).collect())
}

/// The header, with a drag handle after every column.
pub fn grid_header<'a>(
    layout: &GridLayout<'_>,
    columns: &[GridColumn],
    widths: &[f32],
) -> Element<'a, Message> {
    let mut header = row![].spacing(0);
    for (index, column) in columns.iter().enumerate() {
        let width = widths.get(index).copied().unwrap_or(column.width);
        let sorted = layout.sort.filter(|sort| sort.column == column.key);

        // The arrow is the only thing that says which way the grid is ordered,
        // and it has to be part of the label rather than a second element: the
        // header is laid out to a fixed width, and an arrow beside the text
        // would push a right-aligned heading off its own column.
        let label = text(match sorted {
            Some(sort) if sort.descending => format!("{} ▼", column.header),
            Some(_) => format!("{} ▲", column.header),
            None => column.header.clone(),
        })
        .size(11)
        .font(theme::MONO)
        .align_x(if column.right {
            iced::alignment::Horizontal::Right
        } else {
            iced::alignment::Horizontal::Left
        })
        .width(Fill);

        let cell: Element<'a, Message> = if column.sortable && !column.header.is_empty() {
            iced::widget::button(label)
                .padding([3, 6])
                .width(Fill)
                .style(theme::sort_header(sorted.is_some()))
                .on_press(Message::SortColumn(
                    layout.scope.clone(),
                    column.key.to_string(),
                ))
                .into()
        } else {
            container(label.color(theme::TEXT_DIM)).padding([3, 6]).into()
        };

        header = header.push(
            column![
                container(cell).height(Fill),
                container(Space::new().height(2)).width(Fill).style(if sorted.is_some() {
                    theme::accent_underline
                } else {
                    theme::no_underline
                }),
            ]
            .width(Length::Fixed(width)),
        );

        let key = width_key(&layout.scope, &column.key);
        header = header.push(
            iced::widget::mouse_area(
                container(Space::new().width(GRIP).height(Length::Fill)).style(theme::grip),
            )
            .interaction(iced::mouse::Interaction::ResizingHorizontally)
            .on_press(Message::BeginColumnResize(
                key.clone(),
                width,
                // The others stay where they are while this one is dragged.
                columns
                    .iter()
                    .zip(widths)
                    .filter(|(other, _)| other.least.is_some() && other.key != column.key)
                    .map(|(other, width)| (width_key(&layout.scope, &other.key), *width))
                    .collect(),
            ))
            .on_double_click(Message::ResetColumnWidth(key)),
        );
    }

    container(header)
        .style(theme::header)
        .height(Length::Fixed(24.0))
        .width(Length::Fixed(grid_total(widths)))
        .into()
}

/// One row, laid out against the same widths the header used.
///
/// The spacer after each cell is what keeps a body cell under its header: the
/// handle occupies real width in the header, so a row that did not leave room
/// for it would drift one handle further left with every column.
pub fn grid_row<'a>(
    widths: &[f32],
    cells: Vec<Element<'a, Message>>,
) -> iced::widget::Row<'a, Message> {
    let mut line = row![].spacing(0);
    for (index, cell) in cells.into_iter().enumerate() {
        let width = widths.get(index).copied().unwrap_or(120.0);
        // Clipped: a row is a fixed height (`ROW_HEIGHT`), and a value
        // drawn past its cell lands on the rows below it.
        line = line.push(container(cell).width(Length::Fixed(width)).clip(true));
        line = line.push(Space::new().width(GRIP));
    }
    line
}

/// An ordinary cell of text.
pub fn grid_cell<'a>(
    value: impl Into<String>,
    right: bool,
    colour: iced::Color,
) -> Element<'a, Message> {
    container(
        text(value.into())
            .size(11)
            .font(theme::MONO)
            .color(colour)
            .wrapping(iced::widget::text::Wrapping::None)
            .align_x(if right {
                iced::alignment::Horizontal::Right
            } else {
                iced::alignment::Horizontal::Left
            })
            .width(Fill),
    )
    .padding([3, 6])
    .width(Fill)
    .into()
}

/// Wraps a header and a body in the scrolling and drag plumbing.
pub fn grid_frame<'a>(
    layout: &GridLayout<'_>,
    widths: &[f32],
    header: Element<'a, Message>,
    body: Element<'a, Message>,
) -> Element<'a, Message> {
    let table = scrollable(
        column![header, rule::horizontal(1).style(theme::hairline), body]
            .width(Length::Fixed(grid_total(widths))),
    )
    .direction(scrollable::Direction::Both {
        vertical: scrollable::Scrollbar::default(),
        horizontal: scrollable::Scrollbar::default(),
    })
    .width(Fill)
    .height(Fill)
    .style(theme::scroller);

    if !layout.resizing {
        return table.into();
    }

    // Only while dragging: the handle is five pixels wide and the cursor leaves
    // it immediately, so the movement has to be tracked by something large
    // enough to keep up with it.
    iced::widget::mouse_area(table)
        .on_move(|point| Message::ColumnResizeMove(point.x))
        .on_release(Message::EndColumnResize)
        .on_exit(Message::EndColumnResize)
        .interaction(iced::mouse::Interaction::ResizingHorizontally)
        .into()
}

/// [`grid_frame`] at its own height, for a page that scrolls by itself: the bar
/// under it has its own room instead of the last row's.
pub fn grid_in_page<'a>(
    layout: &GridLayout<'_>,
    widths: &[f32],
    header: Element<'a, Message>,
    body: Element<'a, Message>,
) -> Element<'a, Message> {
    let table = scrollable(
        column![header, rule::horizontal(1).style(theme::hairline), body]
            .width(Length::Fixed(grid_total(widths))),
    )
    .direction(scrollable::Direction::Horizontal(scrollable::Scrollbar::default().spacing(2)))
    .width(Fill)
    .style(theme::scroller);
    if !layout.resizing {
        return table.into();
    }
    iced::widget::mouse_area(table)
        .on_move(|point| Message::ColumnResizeMove(point.x))
        .on_release(Message::EndColumnResize)
        .on_exit(Message::EndColumnResize)
        .interaction(iced::mouse::Interaction::ResizingHorizontally)
        .into()
}

/// A row of a [`list_grid`].
pub struct ListRow {
    /// Each cell's text, its colour, and what it sorts by.
    pub cells: Vec<(String, iced::Color, SortKey)>,
    pub press: Option<Message>,
    pub active: bool,
}

/// A text cell that sorts as it reads.
pub fn text_of(value: impl Into<String>) -> (String, iced::Color, SortKey) {
    let value = value.into();
    let key = SortKey::text(&value);
    (value, theme::TEXT, key)
}

/// A count, sorted by its size.
pub fn count_of(value: u64) -> (String, iced::Color, SortKey) {
    let colour = if value == 0 { theme::TEXT_FAINT } else { theme::TEXT };
    (count(value), colour, SortKey::number(value as f64))
}

/// A size, sorted by its bytes.
pub fn bytes_of(value: u64) -> (String, iced::Color, SortKey) {
    let colour = if value == 0 { theme::TEXT_FAINT } else { theme::TEXT };
    (bytes(value), colour, SortKey::number(value as f64))
}

/// A grid of plain cells whose rows may be picked: sorted, resized and
/// scrolled like every other. `empty` is said in place of no rows.
pub fn list_grid<'a>(
    studio: &'a Studio,
    scope: &'static str,
    columns: Vec<GridColumn>,
    mut rows: Vec<ListRow>,
    empty: &str,
) -> Element<'a, Message> {
    if rows.is_empty() {
        return faint(empty.to_string());
    }
    let layout = GridLayout::new(studio, scope);
    sort_rows(&layout, &mut rows, |row, key| {
        columns
            .iter()
            .position(|c| c.key == key)
            .and_then(|at| row.cells.get(at))
            .map_or(SortKey::Empty, |(_, _, key)| key.clone())
    });
    if !columns.iter().any(|c| c.least.is_some()) {
        return list_body(&layout, &columns, &column_widths(&layout, &columns), &rows);
    }
    iced::widget::responsive(move |size| {
        let layout = GridLayout::new(studio, scope);
        list_body(&layout, &columns, &fitted_widths(&layout, &columns, grid_room(size, rows.len())), &rows)
    })
    .into()
}

fn list_body<'a>(
    layout: &GridLayout<'_>,
    columns: &[GridColumn],
    widths: &[f32],
    rows: &[ListRow],
) -> Element<'a, Message> {
    let total = grid_total(widths);
    let mut body = column![].spacing(0);
    for (index, row) in rows.iter().enumerate() {
        let cells = row
            .cells
            .iter()
            .enumerate()
            .map(|(at, (value, colour, _))| {
                grid_cell(elide(value, 220).into_owned(), columns.get(at).is_some_and(|c| c.right), *colour)
            })
            .collect();
        let line = container(grid_row(widths, cells)).width(Length::Fixed(total)).height(Length::Fixed(ROW_HEIGHT));
        let line: Element<'a, Message> = match row.press.clone() {
            Some(message) => {
                button(line).padding(0).style(theme::tree_item(row.active)).on_press(message).into()
            }
            None => line.into(),
        };
        body = body.push(grid_stripe(index, line));
    }
    grid_frame(layout, widths, grid_header(layout, columns, widths), body.into())
}

/// A page before its first answer, or without a server that has it.
pub fn placeholder<'a>(title: &str, body: &str) -> Element<'a, Message> {
    container(
        column![
            text(title.to_string()).size(15).color(theme::TEXT),
            container(Space::new().height(2)).width(72).style(theme::accent_underline),
            text(body.to_string()).size(12).color(theme::TEXT_DIM),
        ]
        .spacing(10)
        .max_width(640),
    )
    .center_x(Fill)
    .center_y(Fill)
    .into()
}

/// Alternating row background, so a long line stays readable across.
pub fn grid_stripe<'a>(index: usize, line: Element<'a, Message>) -> Element<'a, Message> {
    if index % 2 == 1 {
        container(line).style(theme::zebra).into()
    } else {
        container(line).into()
    }
}

/// Height every body row of a virtualised grid is laid out at.
///
/// Fixed, and it has to be: the window below is computed by dividing a scroll
/// offset by it, so a row that grew would put every row after it in the wrong
/// place. Everything a row can contain — a value, a cell being edited, a
/// delete button — is built to this height.
pub const ROW_HEIGHT: f32 = 24.0;

/// Rows kept above and below the visible window.
///
/// Scrolling produces the offset for a frame that has already been laid out, so
/// a window with no margin shows a band of nothing during a fast drag. Eight
/// rows is about a third of a screen, which is more than a frame of travel at
/// any plausible scroll speed.
const OVERSCAN: usize = 8;

/// Which rows a virtualised grid needs to build.
///
/// Returns the half-open range, and the pixel heights of the spacers that stand
/// in for what is left out — those are what keep the scrollbar the length it
/// would have been.
pub fn visible_rows(
    total: usize,
    offset_y: f32,
    viewport_height: f32,
) -> (std::ops::Range<usize>, f32, f32) {
    if total == 0 {
        return (0..0, 0.0, 0.0);
    }

    let first = ((offset_y / ROW_HEIGHT).floor() as usize).saturating_sub(OVERSCAN);
    let visible = (viewport_height / ROW_HEIGHT).ceil() as usize + OVERSCAN * 2 + 1;
    let last = (first + visible).min(total);
    let first = first.min(last);

    (
        first..last,
        first as f32 * ROW_HEIGHT,
        (total - last) as f32 * ROW_HEIGHT,
    )
}

/// Whether a grid of this size is worth virtualising.
///
/// Below the threshold the spacers and the arithmetic cost more than the rows
/// they save, and every row being present keeps the simple case simple.
pub fn should_virtualise(total: usize) -> bool {
    total > 300
}

/// A result set, whose columns are whatever the server returned.
///
/// The other grids know their columns at compile time; this one derives them —
/// including the default width, from the widest value on the page.
pub fn result_grid<'a>(
    grid: &'a Grid,
    layout: GridLayout<'a>,
    numeric: impl Fn(usize) -> bool + 'a,
    cell: impl Fn(usize, usize, Option<&'a str>) -> Element<'a, Message> + 'a,
    trailing: Option<Box<dyn Fn(usize) -> Element<'a, Message> + 'a>>,
) -> Element<'a, Message> {
    let columns: Vec<GridColumn> = grid
        .columns
        .iter()
        .enumerate()
        .map(|(index, name)| {
            if let Some(shown) = &layout.shown {
                let width = shown.widths.get(index).copied().unwrap_or(120.0);
                let mut column = GridColumn::new(name.clone(), name.clone(), width);
                column.right = shown.numeric.get(index).copied().unwrap_or(false);
                return column;
            }
            let widest = grid
                .rows
                .iter()
                .filter_map(|row| row.get(index))
                .map(|value| value.as_deref().map_or(4, str::len))
                .max()
                .unwrap_or(0);
            // A result of one column — an EXPLAIN's `QUERY PLAN` — has the
            // grid's whole width to itself.
            let width = if grid.columns.len() == 1 {
                default_width_alone(name, widest)
            } else {
                default_width(name, widest)
            };
            let mut column = GridColumn::new(name.clone(), name.clone(), width);
            column.right = numeric(index);
            column
        })
        .collect();

    let widths = column_widths(&layout, &columns);
    let mut header = grid_header(&layout, &columns, &widths);
    let mut total = grid_total(&widths);

    // Display position to source row. `None` — no sort, or a sort the server
    // already applied — means the two are the same, and a five-thousand-entry
    // identity vector is not built to say so.
    let sorted;
    let order: Option<&[usize]> = match &layout.shown {
        Some(shown) => shown.order.as_deref(),
        None => {
            sorted = sorted_order(&layout, grid);
            sorted.as_deref()
        }
    };
    // Fewer than the result holds, while something is searched for in it.
    let rows = order.map_or(grid.rows.len(), <[usize]>::len);
    let source = |display: usize| order.map_or(display, |order| order[display]);

    if trailing.is_some() {
        total += 70.0;
        header = container(
            row![header, Space::new().width(Length::Fixed(70.0))]
        )
        .style(theme::header)
        .into();
    }

    // Only the rows that can be seen. A five-thousand-row page is twelve
    // thousand cells a frame otherwise, which measured at 20.7 ms — past the
    // frame budget before anything is drawn.
    let virtualise = should_virtualise(rows);
    let (window, above, below) = if virtualise {
        let (offset, height) = layout.viewport.unwrap_or((0.0, 900.0));
        visible_rows(rows, offset, height)
    } else {
        (0..rows, 0.0, 0.0)
    };

    let mut body = column![].spacing(0);
    if above > 0.0 {
        // Stands in for the rows above, so the scrollbar is the length the
        // whole result deserves rather than the length of what is built.
        body = body.push(Space::new().height(Length::Fixed(above)));
    }
    for display in window.clone() {
        // Everything addressed *by row* — an edit, a delete — is addressed by
        // the source index, not by where the row happens to be on screen. A
        // sorted grid that handed out display positions would edit whichever
        // row used to be there.
        let row_index = source(display);
        let values = &grid.rows[row_index];
        let cells: Vec<Element<'_, Message>> = values
            .iter()
            .enumerate()
            .map(|(column_index, value)| cell(row_index, column_index, value.as_deref()))
            .collect();
        let mut line = grid_row(&widths, cells);
        if let Some(trailing) = &trailing {
            line = line.push(container(trailing(row_index)).width(Length::Fixed(70.0)));
        }
        let row_element = container(line)
            .width(Length::Fixed(total))
            .height(Length::Fixed(ROW_HEIGHT));
        body = body.push(grid_stripe(display, row_element.into()));
    }
    if below > 0.0 {
        body = body.push(Space::new().height(Length::Fixed(below)));
    }

    grid_frame_with_total(&layout, total, header, body.into())
}

/// [`grid_frame`], for a grid whose total width is not just its columns.
pub fn grid_frame_with_total<'a>(
    layout: &GridLayout<'_>,
    total: f32,
    header: Element<'a, Message>,
    body: Element<'a, Message>,
) -> Element<'a, Message> {
    let mut table = scrollable(
        column![header, rule::horizontal(1).style(theme::hairline), body]
            .width(Length::Fixed(total)),
    )
    .direction(scrollable::Direction::Both {
        vertical: scrollable::Scrollbar::default(),
        horizontal: scrollable::Scrollbar::default(),
    })
    .width(Fill)
    .height(Fill)
    .style(theme::scroller);

    if let Some(on_scroll) = layout.on_scroll {
        table = table.on_scroll(on_scroll);
    }

    if !layout.resizing {
        return table.into();
    }

    iced::widget::mouse_area(table)
        .on_move(|point| Message::ColumnResizeMove(point.x))
        .on_release(Message::EndColumnResize)
        .on_exit(Message::EndColumnResize)
        .interaction(iced::mouse::Interaction::ResizingHorizontally)
        .into()
}

/// A `(metric, value, detail)` list, as a resizable grid.
///
/// Four screens show one of these — the overview, a table's statistics, the
/// replication counters, whatever a server says about backups — and all four
/// had the same fixed 200-to-280px metric column, which truncates a data
/// directory path and a long setting name alike. One implementation, and the
/// columns move.
pub fn metric_grid<'a>(studio: &'a Studio, scope: String, stats: &'a [Stat]) -> Element<'a, Message> {
    iced::widget::responsive(move |size| metric_body(studio, &scope, stats, grid_room(size, stats.len()))).into()
}

fn metric_body<'a>(studio: &'a Studio, scope: &str, stats: &'a [Stat], room: f32) -> Element<'a, Message> {
    let layout = GridLayout::new(studio, scope);
    let specs = vec![
        GridColumn::new("metric", "METRIC", 250.0).flex(180.0),
        GridColumn::new("value", "VALUE", 220.0).flex(150.0),
        GridColumn::new("detail", "WHAT IT IS", 460.0).flex(200.0),
    ];
    let widths = fitted_widths(&layout, &specs, room);
    let total = grid_total(&widths);

    // By name to find one, or by value to see which of forty figures is the
    // large one. The values are mostly numbers written as text, which is why
    // `SortKey::cell` decides that per value rather than per column.
    let mut stats: Vec<&Stat> = stats.iter().collect();
    sort_rows(&layout, &mut stats, |stat, column| match column {
        "value" => SortKey::cell(Some(&stat.value)),
        "detail" => SortKey::text(&stat.detail),
        _ => SortKey::text(&stat.metric),
    });

    let mut body = column![].spacing(0);
    for (index, stat) in stats.iter().enumerate() {
        // A boolean is the one value worth colouring: on a status page it is
        // usually the answer, and reading it should not need the label.
        let colour = match stat.value.trim() {
            "true" | "on" | "t" => theme::OK,
            "false" | "off" | "f" => theme::TEXT_DIM,
            _ => theme::TEXT,
        };
        let line = grid_row(
            &widths,
            vec![
                grid_cell(stat.metric.clone(), false, theme::TEXT_DIM),
                grid_cell(format_metric(&stat.metric, &stat.value), false, colour),
                grid_cell(stat.detail.clone(), false, theme::TEXT_FAINT),
            ],
        );
        body = body.push(grid_stripe(
            index,
            container(line).width(Length::Fixed(total)).into(),
        ));
    }

    grid_frame(
        &layout,
        &widths,
        grid_header(&layout, &specs, &widths),
        body.into(),
    )
}

/// [`metric_grid`] at its own height, for a page that scrolls: no bar inside
/// the bar, no row cut in half, and what a metric means in full.
pub fn metric_rows(studio: &Studio, scope: impl Into<String>, stats: &[Stat]) -> Element<'static, Message> {
    let layout = GridLayout::new(studio, scope);
    let specs = vec![GridColumn::new("metric", "METRIC", 270.0), GridColumn::new("value", "VALUE", 250.0)];
    let widths = column_widths(&layout, &specs);
    let mut stats: Vec<&Stat> = stats.iter().collect();
    sort_rows(&layout, &mut stats, |stat, column| match column {
        "value" => SortKey::cell(Some(&stat.value)),
        _ => SortKey::text(&stat.metric),
    });
    let mut body = column![grid_header(&layout, &specs, &widths), rule::horizontal(1).style(theme::hairline)].width(Fill);
    for (index, stat) in stats.into_iter().enumerate() {
        let (value, colour) = match stat.value.trim() {
            "" if names_a_failure(&stat.metric) => ("none".to_string(), theme::TEXT_FAINT),
            _ if in_trouble(stat) => (format_metric(&stat.metric, &stat.value), theme::BAD),
            "true" | "on" | "t" => (stat.value.clone(), theme::OK),
            "false" | "off" | "f" => (stat.value.clone(), theme::TEXT_DIM),
            _ => (format_metric(&stat.metric, &stat.value), theme::TEXT),
        };
        body = body.push(grid_stripe(
            index,
            row![
                text(stat.metric.clone()).size(12).font(theme::MONO).color(theme::TEXT_DIM).width(Length::Fixed(widths[0])),
                text(value).size(12).font(theme::MONO).color(colour).width(Length::Fixed(widths[1])),
                text(stat.detail.clone()).size(11).color(theme::TEXT_FAINT).width(Fill),
            ]
            .spacing(6)
            .padding([2, 6])
            .into(),
        ));
    }
    let body: Element<'static, Message> = body.into();
    if !layout.resizing {
        return body;
    }
    iced::widget::mouse_area(body)
        .on_move(|point| Message::ColumnResizeMove(point.x))
        .on_release(Message::EndColumnResize)
        .on_exit(Message::EndColumnResize)
        .into()
}

/// Whether a metric is blank, zero or false unless something went wrong.
pub fn names_a_failure(metric: &str) -> bool {
    ["fail", "panic", "poison", "error", "held_by"].iter().any(|word| metric.contains(word))
}

/// Whether it did.
pub fn in_trouble(stat: &Stat) -> bool {
    names_a_failure(&stat.metric)
        && !matches!(stat.value.trim(), "" | "0" | "false" | "f" | "off" | "none" | "(none)" | "(never)")
        // Counts since the start that a server retries by itself.
        && !stat.metric.contains("replication")
}

/// A plain cell: the value, or a marked `NULL`.
///
/// The marker is dim and italic-adjacent rather than the literal text `NULL`,
/// because a `TEXT` column can hold the four characters `NULL` and the two must
/// not look the same.
pub fn plain_cell(value: Option<&str>, numeric: bool) -> Element<'_, Message> {
    let content: Element<'_, Message> = match value {
        None => text("∅").size(12).font(theme::MONO).color(theme::TEXT_FAINT).into(),
        // An encrypted column's value, read by a role without its vault's
        // SELECT (RasterizedDB enterprise): what it is, not base64 noise.
        Some(v) if v.starts_with("rdbenc1:") => text("encrypted: no access to its vault")
            .size(12)
            .font(theme::MONO)
            .color(theme::TEXT_FAINT)
            .wrapping(iced::widget::text::Wrapping::None)
            .into(),
        // Not the same as NULL, and nothing to see otherwise.
        Some("") => text("(empty)").size(11).font(theme::MONO).color(theme::TEXT_FAINT).into(),
        // One line, cut at the cell's edge rather than wrapped onto the
        // rows below; a narrow column is widened by dragging its edge.
        Some(text_value) => text(elide(text_value, 220))
            .size(12)
            .font(theme::MONO)
            .color(theme::TEXT)
            .wrapping(iced::widget::text::Wrapping::None)
            .align_x(if numeric {
                iced::alignment::Horizontal::Right
            } else {
                iced::alignment::Horizontal::Left
            })
            .width(Fill)
            .into(),
    };
    container(content).padding([3, 6]).width(Fill).into()
}

/// Shortens a value that would otherwise be a page of text in one cell.
/// Shortens a value that would otherwise be a page of text in one cell.
///
/// Borrows when there is nothing to do, which is the overwhelmingly common
/// case: this runs for every cell of every grid on every redraw, and the
/// unconditional `replace` it used to start with allocated a `String` per cell
/// per frame whether or not the value contained a newline.
pub fn elide(value: &str, limit: usize) -> std::borrow::Cow<'_, str> {
    let needs_flattening = value.as_bytes().iter().any(|b| *b == b'\n' || *b == b'\r');

    if !needs_flattening {
        // `len` first: it bounds `chars().count()` from above, so a short value
        // never pays for the scan.
        if value.len() <= limit {
            return std::borrow::Cow::Borrowed(value);
        }
        if value.chars().count() <= limit {
            return std::borrow::Cow::Borrowed(value);
        }
        let head: String = value.chars().take(limit - 1).collect();
        return std::borrow::Cow::Owned(format!("{}…", head));
    }

    let flattened = value.replace(['\n', '\r'], "⏎");
    if flattened.chars().count() <= limit {
        return std::borrow::Cow::Owned(flattened);
    }
    let head: String = flattened.chars().take(limit - 1).collect();
    std::borrow::Cow::Owned(format!("{}…", head))
}

/// The LEDGER page's destructive statements, through the confirmation
/// dialog, reloading the page once run.
#[cfg(feature = "enterprise")]
fn ledger_confirm(title: String, body: String, statement: String) -> Message {
    Message::Confirm { title, body, statement, refresh: Refresh::Ledger }
}

/// Wraps a destructive statement in a confirmation.
pub fn confirm(title: &str, body: String, statement: String, refresh: Refresh) -> Message {
    Message::Confirm {
        title: title.to_string(),
        body,
        statement,
        refresh,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn columns() -> Vec<GridColumn> {
        vec![
            GridColumn::new("name", "NAME", 200.0),
            GridColumn::new("size", "SIZE", 90.0).right(),
        ]
    }

    fn layout<'a>(widths: &'a HashMap<String, f32>, scope: &str) -> GridLayout<'a> {
        GridLayout {
            widths,
            scope: scope.to_string(),
            resizing: false,
            viewport: None,
            on_scroll: None,
            sort: None,
            sorted_by_server: false,
            shown: None,
        }
    }

    fn sorted<'a>(
        widths: &'a HashMap<String, f32>,
        sort: &'a GridSort,
        scope: &str,
    ) -> GridLayout<'a> {
        GridLayout { sort: Some(sort), ..layout(widths, scope) }
    }

    fn by(column: &str, descending: bool) -> GridSort {
        GridSort { column: column.to_string(), descending }
    }

    #[test]
    fn a_column_falls_back_to_its_default() {
        let widths = HashMap::new();
        assert_eq!(column_widths(&layout(&widths, "tables"), &columns()), vec![200.0, 90.0]);
    }

    #[test]
    fn a_dragged_width_wins() {
        let mut widths = HashMap::new();
        widths.insert(width_key("tables", "name"), 340.0);
        assert_eq!(column_widths(&layout(&widths, "tables"), &columns()), vec![340.0, 90.0]);
    }

    #[test]
    fn flexible_columns_make_a_grid_fit() {
        let columns = vec![
            GridColumn::new("statement", "STATEMENT", 600.0).flex(200.0),
            GridColumn::new("rows", "ROWS", 100.0).right(),
            GridColumn::new("user", "USER", 100.0).flex(50.0),
        ];
        let none = HashMap::new();
        let fitted = |room: f32| fitted_widths(&layout(&none, "g"), &columns, room);
        for room in [365.0 + GRIP, 500.0, 900.0, 1600.0] {
            let widths = fitted(room);
            assert!((grid_total(&widths) - room).abs() < 0.01, "{room}: {widths:?}");
            assert!(widths[0] >= 200.0 && widths[1] == 100.0 && widths[2] >= 50.0, "{room}: {widths:?}");
        }
        // Too narrow for all three: two fill it, and none is cut in half.
        let widths = fitted(340.0);
        assert!((grid_total(&widths[..2]) - 340.0).abs() < 0.01, "{widths:?}");
        // No room at all is a pane not laid out yet.
        assert_eq!(fitted(0.0), vec![600.0, 100.0, 100.0]);

        let mut dragged = HashMap::new();
        dragged.insert(width_key("g", "statement"), 640.0);
        assert_eq!(fitted_widths(&layout(&dragged, "g"), &columns, 500.0)[0], 640.0);
    }

    /// Two grids both have a `name` column, and they are not the same column.
    /// Without the scope, widening one would widen the other.
    #[test]
    fn widths_do_not_leak_between_grids() {
        let mut widths = HashMap::new();
        widths.insert(width_key("tables", "name"), 340.0);
        assert_eq!(
            column_widths(&layout(&widths, "replication"), &columns()),
            vec![200.0, 90.0]
        );
    }

    /// The header spends real width on its handles. A body that did not leave
    /// room for them would drift one handle further left with every column —
    /// the failure this whole factoring exists to prevent.
    #[test]
    fn the_total_accounts_for_every_handle() {
        assert_eq!(grid_total(&[200.0, 90.0]), 200.0 + 90.0 + GRIP * 2.0);
        assert_eq!(grid_total(&[]), 0.0);
    }

    /// A column narrower than about fifteen characters truncates most real
    /// values, and one wider than the screen helps nobody.
    #[test]
    fn a_default_width_is_bounded() {
        assert_eq!(default_width("id", 1), 120.0, "short content still gets a usable column");
        assert_eq!(default_width("x", 400), 560.0, "one enormous value does not take the screen");
        let middling = default_width("email", 30);
        assert!(middling > 120.0 && middling < 560.0, "{middling}");
    }

    /// The header is what is measured when nobody has dragged, so a long
    /// header must not be clipped by a short column of values.
    #[test]
    fn a_long_header_widens_its_own_column() {
        assert!(default_width("RECLAIMABLE_BYTES", 2) > default_width("N", 2));
    }

    // --- sorting

    /// The whole reason the views hand back a key instead of the rendered
    /// cell: `1.2 GiB` and `900 MiB` order the wrong way round as text.
    #[test]
    fn figures_sort_by_magnitude_and_not_by_their_formatting() {
        let widths = HashMap::new();
        let sort = by("size", false);
        let mut rows = vec![("a", 900u64 * 1024 * 1024), ("b", 1288490188), ("c", 512)];
        sort_rows(&sorted(&widths, &sort, "tables"), &mut rows, |(_, size), _| {
            SortKey::number(*size as f64)
        });
        assert_eq!(rows.iter().map(|(name, _)| *name).collect::<Vec<_>>(), ["c", "a", "b"]);
    }

    /// Ascending, then descending. The order has to actually reverse, not just
    /// redraw the arrow.
    #[test]
    fn a_second_click_reverses_the_order() {
        let widths = HashMap::new();
        let sort = by("name", true);
        let mut rows = vec!["carol", "alice", "bob"];
        sort_rows(&sorted(&widths, &sort, "tables"), &mut rows, |row, _| SortKey::text(row));
        assert_eq!(rows, ["carol", "bob", "alice"]);
    }

    /// A row with nothing in the sorted column is not what somebody sorting by
    /// it is looking for, in either direction.
    #[test]
    fn missing_values_stay_at_the_bottom_both_ways() {
        let widths = HashMap::new();
        for descending in [false, true] {
            let sort = by("key", descending);
            let mut rows = vec![Some(2.0), None, Some(1.0), None];
            sort_rows(&sorted(&widths, &sort, "g"), &mut rows, |row, _| match row {
                Some(value) => SortKey::number(*value),
                None => SortKey::Empty,
            });
            assert_eq!(&rows[2..], &[None, None], "descending = {descending}");
        }
    }

    /// Rows the column does not tell apart keep the order the server sent them
    /// in, which is the only order left that means anything.
    #[test]
    fn ties_keep_the_servers_order() {
        let widths = HashMap::new();
        let sort = by("kind", false);
        let mut rows = vec![("first", "wal"), ("second", "wal"), ("third", "wal")];
        sort_rows(&sorted(&widths, &sort, "backup"), &mut rows, |(_, kind), _| {
            SortKey::text(kind)
        });
        assert_eq!(
            rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            ["first", "second", "third"]
        );
    }

    /// An unsorted grid is left exactly as it arrived — no sort is the state
    /// every grid starts in and the one the third click returns it to.
    #[test]
    fn an_unsorted_grid_is_left_alone() {
        let widths = HashMap::new();
        let mut rows = vec!["c", "a", "b"];
        sort_rows(&layout(&widths, "tables"), &mut rows, |row, _| SortKey::text(row));
        assert_eq!(rows, ["c", "a", "b"]);
    }

    fn grid() -> Grid {
        Grid {
            total: None,
            columns: vec!["id".into(), "name".into()],
            rows: vec![
                vec![Some("10".into()), Some("carol".into())],
                vec![Some("2".into()), Some("alice".into())],
                vec![None, Some("bob".into())],
            ],
            tag: String::new(),
        }
    }

    /// A result set carries no types, so the values decide: an `id` column
    /// that ordered as text would run 1, 10, 100, 2.
    #[test]
    fn a_result_column_of_numbers_sorts_as_numbers() {
        let widths = HashMap::new();
        let sort = by("id", false);
        let order = sorted_order(&sorted(&widths, &sort, "query"), &grid()).unwrap();
        assert_eq!(order, vec![1, 0, 2], "the NULL row belongs last");
    }

    /// The indices are into the result, not positions on screen: an edit or a
    /// delete addressed by display position would hit the wrong row.
    #[test]
    fn a_sorted_result_still_points_at_its_own_rows() {
        let widths = HashMap::new();
        let sort = by("name", false);
        let grid = grid();
        let order = sorted_order(&sorted(&widths, &sort, "query"), &grid).unwrap();
        let names: Vec<&str> = order
            .iter()
            .map(|index| grid.rows[*index][1].as_deref().unwrap())
            .collect();
        assert_eq!(names, ["alice", "bob", "carol"]);
    }

    /// Run a different statement and the old sort names a column the new
    /// result does not have. That is not an error and not a panic; it is an
    /// unsorted grid.
    #[test]
    fn a_sort_on_a_column_that_is_gone_orders_nothing() {
        let widths = HashMap::new();
        let sort = by("vanished", false);
        assert!(sorted_order(&sorted(&widths, &sort, "query"), &grid()).is_none());
    }

    /// The data browser's rows are ordered by the server. Sorting them again
    /// here would rearrange the page in hand under a heading that claims to
    /// order the whole table.
    #[test]
    fn a_server_sorted_grid_is_not_sorted_twice() {
        let widths = HashMap::new();
        let sort = by("id", true);
        let layout = GridLayout {
            sorted_by_server: true,
            ..sorted(&widths, &sort, "data:users")
        };
        assert!(sorted_order(&layout, &grid()).is_none());
        assert!(layout.sort.is_some(), "the header still shows which way it is sorted");
    }

    // --- virtualisation

    /// The spacers stand in for what is not built, so the scrollbar is the
    /// length the whole result deserves. If they and the window disagree, the
    /// grid scrolls to the wrong rows.
    #[test]
    fn the_window_and_its_spacers_account_for_every_row() {
        for (total, offset, height) in [
            (5000usize, 0.0f32, 900.0f32),
            (5000, 4800.0, 900.0),
            (5000, 119_000.0, 900.0),
            (301, 0.0, 900.0),
            (1, 0.0, 900.0),
        ] {
            let (window, above, below) = visible_rows(total, offset, height);
            assert_eq!(
                above / ROW_HEIGHT + window.len() as f32 + below / ROW_HEIGHT,
                total as f32,
                "total {total} offset {offset} lost rows"
            );
            assert!(window.end <= total, "window ran past the end: {window:?}");
        }
    }

    /// Scrolled to the top, the window starts at the top.
    #[test]
    fn the_first_screen_starts_at_the_first_row() {
        let (window, above, _) = visible_rows(5000, 0.0, 900.0);
        assert_eq!(window.start, 0);
        assert_eq!(above, 0.0);
        assert!(window.end > 30, "a 900px window holds more than 30 rows: {window:?}");
    }

    /// Scrolled somewhere in the middle, the window covers what is on screen
    /// plus a margin — a window with no margin shows a band of nothing while
    /// the scroll offset catches up.
    #[test]
    fn the_window_covers_the_screen_with_margin() {
        let offset = 2400.0;
        let (window, _, _) = visible_rows(5000, offset, 900.0);
        let first_visible = (offset / ROW_HEIGHT) as usize;
        let last_visible = ((offset + 900.0) / ROW_HEIGHT) as usize;
        assert!(window.start < first_visible, "no margin above: {window:?}");
        assert!(window.end > last_visible, "no margin below: {window:?}");
    }

    /// An offset past the end must not produce a backwards range.
    #[test]
    fn scrolling_past_the_end_is_not_a_panic() {
        let (window, above, below) = visible_rows(10, 100_000.0, 900.0);
        assert!(window.start <= window.end, "{window:?}");
        assert!(above >= 0.0 && below >= 0.0);
    }

    #[test]
    fn an_empty_grid_has_an_empty_window() {
        let (window, above, below) = visible_rows(0, 0.0, 900.0);
        assert!(window.is_empty());
        assert_eq!((above, below), (0.0, 0.0));
    }

    /// Below the threshold, everything is built — the spacers and the
    /// arithmetic would cost more than the rows they save.
    #[test]
    fn small_grids_are_not_virtualised() {
        assert!(!should_virtualise(0));
        assert!(!should_virtualise(200));
        assert!(should_virtualise(5000));
    }
}
