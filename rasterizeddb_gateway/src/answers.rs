//! What a client's messages are still owed.
//!
//! The PostgreSQL protocol numbers nothing: a client takes the next answer
//! for the answer to its oldest unanswered message. One answer too many, or
//! one too few, and every later one is read as another's, with no error
//! anywhere. [`Owed`] follows both directions, so a session can end instead.

use std::collections::VecDeque;

/// The client's messages not yet answered, and whether it is in a COPY.
#[derive(Default)]
pub(crate) struct Owed {
    asked: VecDeque<u8>,
    /// An extended message failed: nothing up to the next Sync is answered.
    skipping: bool,
    /// Between CopyInResponse and the client's CopyDone or CopyFail.
    copying: bool,
}

impl Owed {
    /// A message of type `t` came from the client.
    pub(crate) fn ask(&mut self, t: u8) {
        if self.copying {
            // Flush and Sync are ignored in a COPY, and CopyData has no
            // answer of its own.
            if matches!(t, b'c' | b'f') {
                self.copying = false;
            }
            return;
        }
        match t {
            b'S' => {
                self.skipping = false;
                self.asked.push_back(t);
            }
            b'P' | b'B' | b'D' | b'E' | b'C' | b'Q' | b'F' if !self.skipping => self.asked.push_back(t),
            _ => {}
        }
    }

    /// A message of type `t` is about to go to the client: whether it can
    /// answer what the client asked next.
    pub(crate) fn answer(&mut self, t: u8) -> bool {
        let front = self.asked.front().copied();
        let fits = match t {
            // A result's rows, and what surrounds a COPY's.
            b'D' | b'd' | b'c' | b'H' => return matches!(front, Some(b'E' | b'Q')),
            // A notice, a notification, a setting's value: at any time.
            b'N' | b'A' | b'S' => return true,
            b'Z' => matches!(front, Some(b'S' | b'Q' | b'F')),
            b'1' => front == Some(b'P'),
            b'2' => front == Some(b'B'),
            b'3' => front == Some(b'C'),
            b't' => return front == Some(b'D'),
            b'n' => front == Some(b'D'),
            b'T' if front != Some(b'D') => return matches!(front, Some(b'E' | b'Q')),
            b'T' => true,
            // A simple query of several statements completes once for each.
            b'C' | b'I' | b's' if front == Some(b'Q') => return true,
            b'C' | b'I' | b's' => front == Some(b'E'),
            b'G' => {
                self.copying = true;
                // A Sync sent behind the COPY's Execute is ignored in it.
                self.asked.truncate(1);
                return matches!(front, Some(b'E' | b'Q'));
            }
            b'E' => {
                self.copying = false;
                if !matches!(front, None | Some(b'S' | b'Q' | b'F')) {
                    while self.asked.front().is_some_and(|t| *t != b'S') {
                        self.asked.pop_front();
                    }
                    self.skipping = self.asked.is_empty();
                }
                return true;
            }
            _ => return false,
        };
        if fits {
            self.asked.pop_front();
            // What a very large batch grew is not kept.
            if self.asked.is_empty() && self.asked.capacity() > 4096 {
                self.asked = VecDeque::new();
            }
        }
        fits
    }

    /// Everything asked has been answered, but for a COPY still going.
    pub(crate) fn settled(&self) -> bool {
        self.copying || self.asked.is_empty()
    }

    /// The client is sending a COPY's data.
    pub(crate) fn copying(&self) -> bool {
        self.copying
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `script`: what the client sends (`>`) and is sent (`<`), in order.
    fn plays(script: &[&str]) -> bool {
        let mut o = Owed::default();
        for step in script {
            let (way, tags) = step.split_at(1);
            for t in tags.bytes() {
                match way {
                    ">" => o.ask(t),
                    _ => {
                        if !o.answer(t) {
                            return false;
                        }
                    }
                }
            }
        }
        o.settled()
    }

    #[test]
    fn whole_exchanges_match() {
        for good in [
            &[">Q", "<TDDCZ", ">Q", "<CTDCZ"][..],
            &[">Q", "<EZ"],
            // Notices and notifications come at any time.
            &["<AN", ">Q", "<NCSZA"],
            &[">PBDES", "<12TDDCZ"],
            &[">PDH", "<1tn", ">BES", "<2CZ"],
            // Several statements, flushed one after the other.
            &[">PBDEH", "<12TDC", ">BEH", "<2s", ">EH", "<C", ">S", "<Z"],
            // Syncs in flight, one of them after an error.
            &[">PBESBESS", "<12EZ2CZZ"],
            // An error in a flushed part: silence up to the Sync.
            &[">PBEBEH", "<12E", ">BEH", ">Q", ">S", "<Z", ">Q", "<CZ"],
            // A flush of nothing owes nothing.
            &[">H", ">SH", "<Z", ">H"],
            // COPY, simple and extended, with a Sync that is ignored in it.
            &[">Q", "<G", ">ddSHdc", "<CZ"],
            &[">PBES", "<12G", ">ddcS", "<CZ"],
            &[">PBES", "<12G", ">dfS", "<EZ", ">Q", "<CZ"],
            &[">Q", "<G", ">d", "<EZ", ">ddc", ">Q", "<CZ"],
            &[">Q", "<HddcCZ"],
        ] {
            assert!(plays(good), "{good:?}");
        }
    }

    #[test]
    fn an_answer_too_many_or_too_few_is_seen() {
        for bad in [
            // An error and a ReadyForQuery for a flush that owes none.
            &[">PBES", "<12CZ", ">H", "<EZ"][..],
            &[">PBEH", "<12EZ"],
            &[">Q", "<CZZ"],
            &[">PBES", "<12C"],
            &[">PBES", "<1CZ"],
            &[">PBES", "<12Z"],
            &[">PBESQ", "<12CCZZ"],
            &[">Q", "<1CZ"],
            &["<D"],
            &[">S", "<CZ"],
            &[">Q", "<?"],
        ] {
            assert!(!plays(bad), "{bad:?}");
        }
    }
}
