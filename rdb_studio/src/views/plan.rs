//! An EXPLAIN as the steps it is made of, indented, with the figures in
//! columns and a bar for where the time went.

use iced::widget::{Space, column, container, row, scrollable, text};
use iced::{Center, Element, Fill, Length};

use crate::app::Message;
use crate::theme;
use crate::workbench::PlanLine;

/// The time a step took itself: its own less that of the steps under it.
fn own_ms(lines: &[PlanLine], at: usize) -> Option<f64> {
    let depth = lines[at].depth;
    let all = lines[at].ms?;
    let mut child: Option<usize> = None;
    let mut under = 0.0;
    for line in lines[at + 1..].iter().filter(|l| l.node) {
        if line.depth <= depth {
            break;
        }
        // The first step below is as deep as the direct ones are.
        let direct = *child.get_or_insert(line.depth);
        if line.depth <= direct {
            under += line.ms.unwrap_or(0.0);
        }
    }
    Some((all - under).max(0.0))
}

/// What the figures take beside a step's name.
const FIGURES: f32 = 680.0;

pub fn view(lines: &[PlanLine]) -> Element<'static, Message> {
    let lines = lines.to_vec();
    iced::widget::responsive(move |size| steps(&lines, size.width)).into()
}

fn steps(lines: &[PlanLine], width: f32) -> Element<'static, Message> {
    let own: Vec<Option<f64>> = (0..lines.len()).map(|at| own_ms(lines, at)).collect();
    let total: f64 = own.iter().flatten().sum();
    let timed = total > 0.0;
    let mut list = column![].spacing(0);
    for (index, line) in lines.iter().enumerate() {
        let share = own[index].filter(|_| timed).map(|ms| ms / total);
        let hot = share.is_some_and(|s| s >= 0.4);
        let indent = line.depth as f32 * 18.0 + if line.node { 0.0 } else { 18.0 };
        let colour = match (line.node, hot) {
            (true, true) => theme::WARN,
            (true, false) => theme::TEXT,
            (false, _) => theme::TEXT_DIM,
        };
        let mut cells = row![
            Space::new().width(Length::Fixed(indent)),
            text(if line.node { "▸" } else { "" }).size(10).font(theme::MONO).color(theme::RUST).width(Length::Fixed(12.0)),
            text(line.text.clone()).size(12).font(theme::MONO).color(colour).width(Fill),
        ]
        .align_y(Center);
        let name = indent + 28.0 + line.text.chars().count() as f32 * 7.4;
        let figures = !line.estimate.is_empty() || !line.actual.is_empty();
        let below = (figures && name + FIGURES > width).then(|| std::mem::replace(&mut cells, row![].align_y(Center)));
        if below.is_some() {
            cells = cells.push(Space::new().width(Length::Fixed(indent + 12.0)));
        }
        if !line.estimate.is_empty() {
            cells = cells.push(
                text(line.estimate.clone()).size(10).font(theme::MONO).color(theme::TEXT_FAINT).width(Length::Fixed(215.0)),
            );
        }
        if !line.actual.is_empty() {
            cells = cells.push(
                text(line.actual.clone()).size(10).font(theme::MONO).color(theme::TEXT_DIM).width(Length::Fixed(255.0)),
            );
        }
        if let (Some(ms), Some(share)) = (own[index], share) {
            cells = cells.push(
                row![
                    container(Space::new().height(8).width(Length::Fixed((share * 90.0) as f32))).style(move |_: &iced::Theme| {
                        container::Style {
                            background: Some(if hot { theme::WARN } else { theme::RUST_DIM }.into()),
                            ..container::Style::default()
                        }
                    }),
                    text(crate::model::timed(ms)).size(10).font(theme::MONO).color(colour),
                ]
                .spacing(6)
                .align_y(Center)
                .width(Length::Fixed(170.0)),
            );
        }
        let cells: Element<'static, Message> = match below {
            Some(name) => column![name, cells].spacing(2).into(),
            None => cells.into(),
        };
        list = list.push(super::grid_stripe(index, container(cells).padding([4, 8]).width(Fill).into()));
    }
    let mut body = column![].spacing(6);
    if timed {
        body = body.push(
            text("The bar is the time of a step itself, without the steps under it.").size(10).color(theme::TEXT_FAINT),
        );
    }
    body.push(scrollable(list).spacing(8).height(Fill).style(theme::scroller)).height(Fill).into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_steps_own_time_leaves_out_its_children() {
        let step = |depth, ms| PlanLine { depth, node: true, ms: Some(ms), ..PlanLine::default() };
        let lines = [step(0, 10.0), step(1, 7.0), step(2, 3.0), step(1, 1.0)];
        assert_eq!(own_ms(&lines, 0), Some(2.0));
        assert_eq!(own_ms(&lines, 1), Some(4.0));
        assert_eq!(own_ms(&lines, 2), Some(3.0));
        // Loops rounded up must not make a step take less than nothing.
        assert_eq!(own_ms(&[step(0, 1.0), step(1, 2.0)], 0), Some(0.0));
    }
}
