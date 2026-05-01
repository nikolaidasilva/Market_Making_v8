use std::collections::VecDeque;
use std::time::{Duration, Instant};

use crate::config::Config;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RiskState {
    Normal,
    Halted,
}

pub struct RiskManager {
    pub state: RiskState,
    pub inventory: i64,
    pub hard_cap: i64,
    pub daily_pnl_cents: i64,
    pub daily_loss_cap_cents: i64,
    pub ws_connected: bool,
    pub last_book_update: Instant,
    pub max_book_staleness: Duration,

    open_yes_legs: VecDeque<i64>,
    open_no_legs: VecDeque<i64>,
    pub realized_pair_profit_cents: i64,
    pub pairs_completed: u64,
}

impl RiskManager {
    pub fn new(config: &Config) -> Self {
        Self {
            state: RiskState::Normal,
            inventory: 0,
            hard_cap: config.hard_cap,
            daily_pnl_cents: 0,
            daily_loss_cap_cents: config.daily_loss_cap_cents,
            ws_connected: false,
            last_book_update: Instant::now(),
            max_book_staleness: Duration::from_secs(5),
            open_yes_legs: VecDeque::new(),
            open_no_legs: VecDeque::new(),
            realized_pair_profit_cents: 0,
            pairs_completed: 0,
        }
    }

    pub fn carry_daily_pnl(&mut self, pnl: i64) {
        self.daily_pnl_cents = pnl;
    }

    fn evaluate_state(&mut self) {
        let prev = self.state;

        if self.inventory.abs() >= self.hard_cap {
            self.state = RiskState::Halted;
            if prev != RiskState::Halted {
                tracing::error!(
                    inventory = self.inventory,
                    hard_cap = self.hard_cap,
                    "HARD CAP HIT — HALTING"
                );
            }
            return;
        }

        if self.daily_pnl_cents <= -self.daily_loss_cap_cents {
            self.state = RiskState::Halted;
            if prev != RiskState::Halted {
                tracing::error!(
                    pnl = self.daily_pnl_cents,
                    cap = self.daily_loss_cap_cents,
                    "DAILY LOSS CAP HIT — HALTING"
                );
            }
            return;
        }

        if !self.ws_connected {
            self.state = RiskState::Halted;
            if prev != RiskState::Halted {
                tracing::warn!("WS disconnected — HALTING");
            }
            return;
        }

        if self.last_book_update.elapsed() > self.max_book_staleness {
            self.state = RiskState::Halted;
            if prev != RiskState::Halted {
                tracing::warn!("Book stale for > {:?} — HALTING", self.max_book_staleness);
            }
            return;
        }

        self.state = RiskState::Normal;
    }

    pub fn tick(&mut self) -> RiskState {
        self.evaluate_state();
        self.state
    }

    pub fn record_fill(
        &mut self,
        side: &str,
        _action: &str,
        yes_price: i64,
        count: i64,
        post_position: i64,
    ) {
        self.inventory = post_position;

        for _ in 0..count {
            if side == "yes" {
                if let Some(no_yes_price) = self.open_no_legs.pop_front() {
                    let no_cost = 100 - no_yes_price;
                    let pair_cost = yes_price + no_cost;
                    let profit = 100 - pair_cost;
                    self.realized_pair_profit_cents += profit;
                    self.daily_pnl_cents += profit;
                    self.pairs_completed += 1;
                    tracing::info!(
                        yes_cost = yes_price,
                        no_cost,
                        pair_cost,
                        profit,
                        running_pnl = self.daily_pnl_cents,
                        pairs = self.pairs_completed,
                        "PAIR COMPLETED"
                    );
                } else {
                    self.open_yes_legs.push_back(yes_price);
                }
            } else {
                let no_cost = 100 - yes_price;
                if let Some(yes_cost) = self.open_yes_legs.pop_front() {
                    let pair_cost = yes_cost + no_cost;
                    let profit = 100 - pair_cost;
                    self.realized_pair_profit_cents += profit;
                    self.daily_pnl_cents += profit;
                    self.pairs_completed += 1;
                    tracing::info!(
                        yes_cost,
                        no_cost,
                        pair_cost,
                        profit,
                        running_pnl = self.daily_pnl_cents,
                        pairs = self.pairs_completed,
                        "PAIR COMPLETED"
                    );
                } else {
                    self.open_no_legs.push_back(yes_price);
                }
            }
        }

        tracing::info!(
            side,
            yes_price,
            count,
            inventory = self.inventory,
            daily_pnl = self.daily_pnl_cents,
            open_yes = self.open_yes_legs.len(),
            open_no = self.open_no_legs.len(),
            "Fill recorded"
        );
    }

    pub fn open_yes_count(&self) -> i64 {
        self.open_yes_legs.len() as i64
    }

    pub fn open_no_count(&self) -> i64 {
        self.open_no_legs.len() as i64
    }

    pub fn set_ws_connected(&mut self, connected: bool) {
        self.ws_connected = connected;
        if !connected {
            self.state = RiskState::Halted;
        }
    }

    pub fn book_updated(&mut self) {
        self.last_book_update = Instant::now();
    }

    pub fn halt(&mut self, reason: &str) {
        tracing::error!(reason, "MANUAL HALT");
        self.state = RiskState::Halted;
    }
}