#![allow(dead_code)]

mod auth;
mod config;
mod execution;
mod market_data;
mod market_finder;
mod risk;
mod ws;

use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

use auth::Credentials;
use config::Config;
use execution::{ExecutionClient, OrderStatus, OrderTracker, TrackedOrder};
use market_data::OrderBook;
use risk::{RiskManager, RiskState};
use ws::{WsManager, WsMessage};

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "kalshi_mm=info".into()),
        )
        .json()
        .init();

    let config = load_config();
    let creds = Arc::new(Credentials::load(config.api_key_id.clone(), &config.private_key_pem));

    tracing::info!(
        series = %config.series_ticker,
        order_size = config.order_size,
        soft_cap = config.soft_cap,
        hard_cap = config.hard_cap,
        min_edge = config.min_edge_cents,
        daily_loss_cap = config.daily_loss_cap_cents,
        refresh_ms = config.quote_refresh_interval.as_millis() as u64,
        rotate_secs = config.market_rotate_before_close_secs,
        stop_new_boxes_secs = config.stop_new_boxes_before_close_secs,
        "Starting Kalshi market maker V8"
    );

    let mut daily_pnl_cents: i64 = 0;

    loop {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .tcp_nodelay(true)
            .build()?;

        let market = match market_finder::find_current_market(&creds, &http, &config.series_ticker).await {
            Ok(m) => m,
            Err(e) => {
                tracing::error!(error = %e, "Failed to find market — retrying in 10s");
                tokio::time::sleep(Duration::from_secs(10)).await;
                continue;
            }
        };

        let ticker = market.ticker.clone();
        let close_time = market
            .close_time
            .as_ref()
            .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
            .map(|dt: chrono::DateTime<chrono::FixedOffset>| dt.with_timezone(&chrono::Utc));

        let secs_left = close_time
            .map(|c| (c - chrono::Utc::now()).num_seconds().max(0))
            .unwrap_or(i64::MAX);

        if secs_left <= config.market_rotate_before_close_secs + 30 {
            tracing::info!(ticker = %ticker, secs_left, "Market too close to expiry — waiting 15s");
            tokio::time::sleep(Duration::from_secs(15)).await;
            continue;
        }

        tracing::info!(
            ticker = %ticker,
            title = %market.title,
            close_time = ?market.close_time,
            secs_left,
            carry_pnl = daily_pnl_cents,
            "Trading market"
        );

        daily_pnl_cents = market_loop(&ticker, &config, &creds, close_time, daily_pnl_cents).await;
        tracing::info!(ticker = %ticker, daily_pnl = daily_pnl_cents, "Market session ended — rotating");

        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

async fn market_loop(
    ticker: &str,
    config: &Config,
    creds: &Arc<Credentials>,
    close_time: Option<chrono::DateTime<chrono::Utc>>,
    carry_pnl: i64,
) -> i64 {
    let mut book = OrderBook::new();
    let mut risk = RiskManager::new(config);
    risk.carry_daily_pnl(carry_pnl);
    let mut tracker = OrderTracker::new();

    let rate_sem = execution::spawn_rate_limiter(config.rate_limit_writes_per_sec);
    let exec = Arc::new(ExecutionClient::new(config, creds.clone(), rate_sem));

    // Load initial position from REST
    match exec.get_position(ticker).await {
        Ok(pos) => {
            risk.inventory = pos;
            tracing::info!(position = pos, "Initial position loaded");
        }
        Err(e) => tracing::error!(error = %e, "Failed to load position — starting at 0"),
    }

    // Spawn WebSocket task
    let (ws_tx, mut ws_rx) = mpsc::unbounded_channel::<WsMessage>();
    let ws_handle = {
        let ws_creds = creds.clone();
        let ws_url = config.ws_url.clone();
        let ws_ticker = ticker.to_string();
        tokio::spawn(async move {
            let ws = WsManager::new(ws_url, ws_creds, ws_ticker);
            if let Err(e) = ws.run(ws_tx).await {
                tracing::error!(error = %e, "WS manager fatal error");
            }
        })
    };
    let mut price_history = crate::market_data::PriceHistory::new(60.0);
    let mut ws_connected = false;
    let mut last_gc = Instant::now();
    let mut last_quote = Instant::now();

    loop {
        // ── Check time to expiry ──
        let time_to_expiry = close_time
            .map(|c| (c - chrono::Utc::now()).num_seconds().max(0))
            .unwrap_or(i64::MAX);

        if time_to_expiry <= config.market_rotate_before_close_secs {
            tracing::info!(time_to_expiry, "Market closing soon — rotating");
            cancel_all(&exec, &mut tracker, ticker).await;
            ws_handle.abort();
            return risk.daily_pnl_cents;
        }

        // ── Drain all pending WS messages (block up to quote_refresh_interval) ──
        let mut messages = Vec::new();
        match tokio::time::timeout(config.quote_refresh_interval, ws_rx.recv()).await {
            Ok(Some(msg)) => {
                messages.push(msg);
                while let Ok(msg) = ws_rx.try_recv() {
                    messages.push(msg);
                }
            }
            Ok(None) => {
                tracing::error!("WS channel closed — halting");
                cancel_all(&exec, &mut tracker, ticker).await;
                ws_handle.abort();
                return risk.daily_pnl_cents;
            }
            Err(_) => {
                // Timeout — no WS messages, fall through to quoting
            }
        }

        // ── Process all WS messages ──
        for ws_msg in messages {
            if !ws_connected {
                risk.set_ws_connected(true);
                ws_connected = true;
            }

            match ws_msg {
                WsMessage::OrderbookSnapshot { market_ticker, yes_levels, no_levels, seq } => {
                    if market_ticker == ticker {
                        book.apply_snapshot(&yes_levels, &no_levels, seq);
                        risk.book_updated();
                        if let Some(mid) = book.midprice() {
                            price_history.push(Instant::now(), mid);
                        }
                    }
                }
                WsMessage::OrderbookDelta { market_ticker, side, price, delta, seq } => {
                    if market_ticker == ticker {
                        if !book.apply_delta(side, price, delta, seq) {
                            tracing::error!("Sequence gap — rotating");
                            risk.halt("sequence_gap");
                            cancel_all(&exec, &mut tracker, ticker).await;
                            ws_handle.abort();
                            return risk.daily_pnl_cents;
                        }
                        risk.book_updated();
                        if let Some(mid) = book.midprice() {
                            price_history.push(Instant::now(), mid);
                        }
                    }
                }   
                WsMessage::Fill { order_id, side, yes_price, count, action, post_position, .. } => {
                        let yes_bbo = book.best_yes_bid();
                        let no_bbo  = book.best_no_bid();
                        let spread  = 100 - yes_bbo - no_bbo;
                        let slippage = if side == "yes" { yes_price - yes_bbo } else { (100 - yes_price) - no_bbo };

                        tracing::info!(
                            order_id = %order_id,
                            side = %side,
                            fill_price = yes_price,
                            yes_bbo,
                            no_bbo,
                            spread_cents = spread,
                            slippage_cents = slippage,   // positive = filled worse than BBO
                            count,
                            post_position,
                            "FILL"
                        );
                    risk.record_fill(&side, &action, yes_price, count, post_position);

                    if let Some(order) = tracker.get_mut(&order_id) {
                        order.remaining -= count;
                        if order.remaining <= 0 {
                            order.status = OrderStatus::Executed;
                        }
                    }
                }
                WsMessage::UserOrder { order_id, status, .. } => {
                    let new_status = match status.as_str() {
                        "resting" => OrderStatus::Resting,
                        "canceled" => OrderStatus::Canceled,
                        "executed" => OrderStatus::Executed,
                        _ => continue,
                    };
                    tracker.update_status(&order_id, new_status);
                    if matches!(new_status, OrderStatus::Canceled | OrderStatus::Executed) {
                        tracker.remove(&order_id);
                    }
                }
                WsMessage::Error { code, message } => {
                    tracing::error!(code, message, "WS error");
                    if message.starts_with("WS disconnect") {
                        ws_connected = false;
                        risk.set_ws_connected(false);
                        book.initialized = false;
                        cancel_all(&exec, &mut tracker, ticker).await;
                    }
                }
                _ => {}
            }
        }

// ── GC tracker ──
        if last_gc.elapsed() > Duration::from_secs(10) {
            tracker.gc(Duration::from_secs(300));
            last_gc = Instant::now();
        }

        // ── Quote every quote_refresh_interval ──
        if last_quote.elapsed() < config.quote_refresh_interval {
            continue;
        }
        last_quote = Instant::now();

        // Step 2: Risk check
        let risk_state = risk.tick();
        if risk_state == RiskState::Halted {
            tracing::debug!(reason = "halted", "Skip cycle");
            cancel_all(&exec, &mut tracker, ticker).await;
            continue;
        }

        // Step 3: Book readiness
        if !book.initialized {
            continue;
        }

        let yes_bid = book.best_yes_bid();
        let no_bid = book.best_no_bid();

        if yes_bid <= 0 || no_bid <= 0 {
            continue;
        }

        // Step 4: Toxic flow protection (Volatility pause)
        let is_toxic = if let Some(z) = price_history.z_score(10.0, Instant::now()) {
            z.abs() > 2.0 // Spike in mid-price over the last 10 seconds
        } else {
            false
        };

        if is_toxic {
            tracing::warn!("Toxic flow detected (high z-score), pulling quotes");
            cancel_all(&exec, &mut tracker, ticker).await;
            continue;
        }

        // Step 5: Inventory Management & Active Hedging (The "Delta Hedge")
        let open_yes = risk.open_yes_count();
        let open_no = risk.open_no_count();
        let net = open_yes - open_no; // Positive = long YES, Negative = long NO

        // Active Hedging: If we hit or breach soft_cap, cross the spread (Taker) to force balance.
        // We only fire 1 lot at a time to prevent taker slippage cascades.
        if net >= config.soft_cap {
            let no_ask = book.best_no_ask(); // We need to buy NO to hedge our YES
            if no_ask > 0 && no_ask <= 100 - yes_bid { // Sanity check the ask price
                tracing::warn!(net, no_ask, "Inventory heavy YES. Firing IOC taker to buy NO.");
                // Fire IOC and let the WS Fill handler update inventory natively
                let _ = exec.place_taker_order(ticker, "no", "buy", no_ask, 1, false).await;
            }
        } else if net <= -config.soft_cap {
            let yes_ask = book.best_yes_ask(); // We need to buy YES to hedge our NO
            if yes_ask > 0 && yes_ask <= 100 - no_bid {
                tracing::warn!(net, yes_ask, "Inventory heavy NO. Firing IOC taker to buy YES.");
                let _ = exec.place_taker_order(ticker, "yes", "buy", yes_ask, 1, false).await;
            }
        }

        // Step 6: 1-Cent Edge Quoting (Join the BBO)
        // We enforce your tight config.min_edge_cents strictly.
        let est_box_cost = yes_bid + no_bid;
        let economic = est_box_cost <= 100 - config.min_edge_cents;

        let time_to_expiry = close_time
            .map(|c| (c - chrono::Utc::now()).num_seconds().max(0))
            .unwrap_or(i64::MAX);
        let near_expiry = time_to_expiry <= config.stop_new_boxes_before_close_secs;

        // Maker Gates: Only quote if we have edge, aren't near expiry, and aren't skewed on that side.
        // If we are heavy YES (net >= soft_cap), quote_yes becomes false, pulling the bid.
        let quote_yes = !near_expiry && economic && net < config.soft_cap;
        let quote_no = !near_expiry && economic && net > -config.soft_cap;

        // Step 7: Active Order Management (Using exact BBO)
        // This relies on the `manage_order` function added previously to amend/cancel ghost orders.
        manage_order(ticker, "yes", yes_bid, quote_yes, config.order_size, &exec, &mut tracker).await;
        manage_order(ticker, "no", no_bid, quote_no, config.order_size, &exec, &mut tracker).await;

    } // End of loop
} // End of market_loop function

async fn cancel_all(exec: &Arc<ExecutionClient>, tracker: &mut OrderTracker, ticker: &str) {
    let ids = tracker.resting_order_ids(ticker);
    if ids.is_empty() {
        return;
    }
    tracing::info!(count = ids.len(), "Canceling all resting orders");
    for attempt in 0..3u32 {
        match exec.batch_cancel(&ids).await {
            Ok(()) => {
                for id in &ids {
                    tracker.remove(id);
                }
                return;
            }
            Err(e) => {
                tracing::warn!(error = %e, attempt, "Cancel all failed, retrying");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
    for id in &ids {
        tracker.remove(id);
    }
}

fn load_config() -> Config {
    if let Ok(contents) = std::fs::read_to_string(".env") {
        for line in contents.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            if let Some((key, val)) = line.split_once('=') {
                let key = key.trim();
                let val = val.trim().trim_matches('"');
                if std::env::var(key).is_err() {
                    unsafe { std::env::set_var(key, val) };
                }
            }
        }
    }

    let mut config = Config::from_env();
    config.api_key_id = std::env::var("KALSHI_KEY_ID").expect("KALSHI_KEY_ID required in .env");
    let key_path =
        std::env::var("KALSHI_PRIVATE_KEY_PATH").expect("KALSHI_PRIVATE_KEY_PATH required in .env");
    config.private_key_pem = std::fs::read_to_string(&key_path)
        .unwrap_or_else(|e| panic!("Failed to read private key from {}: {}", key_path, e));

    tracing::info!(key_id = %config.api_key_id, series = %config.series_ticker, "Config loaded");
    config
}
async fn manage_order(
    ticker: &str,
    side: &str,
    target_price: i64,
    should_quote: bool,
    size: i64,
    exec: &Arc<ExecutionClient>,
    tracker: &mut OrderTracker,
) {
    let resting_opt = if side == "yes" {
        tracker.resting_bid(ticker).cloned()
    } else {
        tracker.resting_ask(ticker).cloned() // 'no' side buys
    };

    match resting_opt {
        Some(resting) => {
            if !should_quote {
                // We shouldn't quote (e.g., hit soft cap or near expiry), pull the resting order.
                if exec.cancel_order(&resting.order_id).await.is_ok() {
                    tracker.remove(&resting.order_id);
                }
            } else if resting.price_cents != target_price {
                // Price moved, amend the resting order to our new target edge.
                match exec.amend_order(&resting.order_id, &resting.client_order_id, ticker, side, "buy", target_price, size).await {
                    Ok(resp) => {
                        // FIX: Update the map BEFORE borrowing the tracker's order list mutably
                        let old_client_id = &resting.client_order_id;
                        let new_client_id = resp.new_client_order_id;
                        let order_id = &resting.order_id;
                        
                        tracker.client_id_map.remove(old_client_id);
                        tracker.client_id_map.insert(new_client_id.clone(), order_id.clone());

                        // Now we can safely mutate the order object itself
                        if let Some(o) = tracker.get_mut(order_id) {
                            o.price_cents = target_price;
                            o.status = OrderStatus::PendingAmend;
                            o.client_order_id = new_client_id;
                        }
                    }
                    Err(e) => {
                        // If amend fails (usually due to a post-only cross race condition), cancel it to be safe.
                        if !e.to_string().contains("Rate limited") {
                            let _ = exec.cancel_order(&resting.order_id).await;
                            tracker.remove(&resting.order_id);
                        }
                    }
                }
            }
        }
        None => {
            if should_quote {
                // No resting order, place a new one at our target price.
                match exec.place_order(ticker, side, "buy", target_price, size).await {
                    Ok(resp) => {
                        tracker.track(TrackedOrder {
                            order_id: resp.order_id.clone(),
                            client_order_id: resp.client_order_id,
                            ticker: ticker.to_string(),
                            side: side.into(),
                            action: "buy".into(),
                            price_cents: target_price,
                            count: size,
                            remaining: size,
                            status: OrderStatus::PendingNew,
                            created_at: Instant::now(),
                        });
                    }
                    Err(_) => {}
                }
            }
        }
    }
}