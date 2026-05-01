use std::time::Duration;

#[derive(Debug, Clone)]
pub struct Config {
    pub api_key_id: String,
    pub private_key_pem: String,
    pub rest_base_url: String,
    pub ws_url: String,
    pub series_ticker: String,

    pub order_size: i64,
    pub soft_cap: i64,
    pub hard_cap: i64,
    pub min_edge_cents: i64,
    pub daily_loss_cap_cents: i64,

    pub rate_limit_writes_per_sec: u32,
    pub rest_timeout: Duration,
    pub market_rotate_before_close_secs: i64,
    pub stop_new_boxes_before_close_secs: i64,
    pub quote_refresh_interval: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            api_key_id: String::new(),
            private_key_pem: String::new(),
            rest_base_url: "https://api.elections.kalshi.com/trade-api/v2".into(),
            ws_url: "wss://api.elections.kalshi.com/trade-api/ws/v2".into(),
            series_ticker: "KXBTC15M".into(),

            order_size: 1,
            soft_cap: 12,
            hard_cap: 25,
            min_edge_cents: 1,
            daily_loss_cap_cents: 500,

            rate_limit_writes_per_sec: 28,
            rest_timeout: Duration::from_millis(400),
            market_rotate_before_close_secs: 150,
            stop_new_boxes_before_close_secs: 60,
            quote_refresh_interval: Duration::from_millis(2000),
        }
    }
}

impl Config {
    pub fn from_env() -> Self {
        let mut c = Self::default();
        if let Ok(v) = std::env::var("SERIES_TICKER") { c.series_ticker = v; }
        if let Ok(v) = std::env::var("ORDER_SIZE") { if let Ok(n) = v.parse() { c.order_size = n; } }
        if let Ok(v) = std::env::var("SOFT_CAP") { if let Ok(n) = v.parse() { c.soft_cap = n; } }
        if let Ok(v) = std::env::var("HARD_CAP") { if let Ok(n) = v.parse() { c.hard_cap = n; } }
        if let Ok(v) = std::env::var("MIN_EDGE_CENTS") { if let Ok(n) = v.parse() { c.min_edge_cents = n; } }
        if let Ok(v) = std::env::var("DAILY_LOSS_CAP") { if let Ok(n) = v.parse() { c.daily_loss_cap_cents = n; } }
        if let Ok(v) = std::env::var("RATE_LIMIT_WPS") { if let Ok(n) = v.parse() { c.rate_limit_writes_per_sec = n; } }
        if let Ok(v) = std::env::var("REST_TIMEOUT_MS") { if let Ok(n) = v.parse::<u64>() { c.rest_timeout = Duration::from_millis(n); } }
        if let Ok(v) = std::env::var("ROTATE_BEFORE_CLOSE_SECS") { if let Ok(n) = v.parse() { c.market_rotate_before_close_secs = n; } }
        if let Ok(v) = std::env::var("STOP_NEW_BOXES_BEFORE_CLOSE_SECS") { if let Ok(n) = v.parse() { c.stop_new_boxes_before_close_secs = n; } }
        if let Ok(v) = std::env::var("QUOTE_REFRESH_MS") { if let Ok(n) = v.parse::<u64>() { c.quote_refresh_interval = Duration::from_millis(n); } }
        if let Ok(v) = std::env::var("REST_BASE_URL") { c.rest_base_url = v; }
        if let Ok(v) = std::env::var("WS_URL") { c.ws_url = v; }
        c
    }
}