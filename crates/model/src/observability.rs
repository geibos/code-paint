use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Requested HTTP policy for the Canvas REST API, not the LAN or WebSocket.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum HttpMode {
    /// Negotiate using the configuration response.
    #[default]
    #[serde(rename = "auto")]
    Auto,
    /// Require HTTP/1.1.
    #[serde(rename = "1.1")]
    Http1,
    /// Require HTTP/2.
    #[serde(rename = "2")]
    Http2,
}

impl HttpMode {
    /// The corresponding CLI spelling.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Http1 => "1.1",
            Self::Http2 => "2",
        }
    }
}

/// Last observed response version and safe categories for calls without a usable outcome.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ChannelStats {
    /// HTTP version from a response, absent until one arrives.
    pub protocol: Option<HttpMode>,
    /// Counts per fixed failure label; never raw errors or request bodies.
    pub failures: BTreeMap<String, u64>,
}

/// HTTP transport observations for a coordinator pass.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct TransportStats {
    /// Requested CLI mode.
    pub requested: HttpMode,
    /// Per-pixel prices.
    pub pricing: ChannelStats,
    /// Pixel submissions.
    pub publish: ChannelStats,
    /// Canvas settings.
    pub config: ChannelStats,
    /// Full RGB downloads.
    pub board: ChannelStats,
}

/// Recent coordinator measurements. Missing estimates are not zero throughput.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Performance {
    /// Duration observed since the latest baseline, at most about one minute.
    pub seconds: f64,
    /// Successful price replies by difficulty in bits.
    pub prices: BTreeMap<u8, u64>,
    /// Expected attempts per quote, averaged in linear units.
    pub mean_hashes: Option<f64>,
    /// Expected work per quote, accounting for memory changes.
    pub mean_kib_hashes: Option<f64>,
    /// Predicted pixels per second given observed price mix and compute capacity.
    pub expected_ps: Option<f64>,
    /// Successful submissions per second over the same interval.
    pub confirmed_ps: Option<f64>,
    /// Signed change in matching pixels per second.
    pub net_ps: Option<f64>,
    /// Signed net rate divided by predicted rate, not clipped to one.
    pub efficiency: Option<f64>,
}
