use super::Runtime;
use core::fmt;

#[derive(Clone, Copy)]
pub(in crate::paint) enum Reason {
    Saturated,
    Idle,
    Sparse,
    NoGain(f64, f64),
    Status(u16),
    Downstream(u16),
    Transport(&'static str),
}

impl fmt::Display for Reason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Saturated => f.write_str("saturated · probing capacity"),
            Self::Idle => f.write_str("low demand · 5 intervals"),
            Self::Sparse => f.write_str("too few completions in 20s"),
            Self::NoGain(before, after) => {
                write!(f, "probe gain below 10% · {before:.1}→{after:.1}/s")
            }
            Self::Status(code) => write!(f, "HTTP {code}"),
            Self::Downstream(code) => write!(f, "downstream POST HTTP {code}"),
            Self::Transport(cause) => write!(f, "transport · {cause}"),
        }
    }
}

pub(in crate::paint) enum Decision {
    Hold,
    Changed(usize, usize, Reason),
}

impl Decision {
    pub(in crate::paint) fn record(self, app: &mut Runtime, lane: &str) {
        if let Self::Changed(from, target, reason) = self {
            app.event(format!("{lane} slots {from}→{target} · {reason}"));
        }
    }
}
