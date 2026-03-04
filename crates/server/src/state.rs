use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{broadcast, RwLock};

use proto::trading::{Order, OrderUpdate};
use proto::market_data::Quote;
use proto::portfolio::Position;
use proto::account::{Balance, TradeRecord};

#[derive(Clone)]
pub struct MockQuote {
    pub symbol: String,
    pub base_price: f64,
    pub last: f64,
    pub bid: f64,
    pub ask: f64,
    pub volume: f64,
}

pub struct AppStateInner {
    pub orders: HashMap<String, Order>,
    pub positions: HashMap<String, Position>,
    pub balances: Vec<Balance>,
    pub trades: Vec<TradeRecord>,
    pub quotes: HashMap<String, MockQuote>,
}

#[derive(Clone)]
pub struct AppState {
    pub inner: Arc<RwLock<AppStateInner>>,
    pub order_update_tx: broadcast::Sender<OrderUpdate>,
    pub quote_tx: broadcast::Sender<Quote>,
    pub trade_tx: broadcast::Sender<proto::market_data::Trade>,
}

impl AppState {
    pub fn new() -> Self {
        let (order_update_tx, _) = broadcast::channel(1024);
        let (quote_tx, _) = broadcast::channel(1024);
        let (trade_tx, _) = broadcast::channel(1024);

        let symbols = vec![
            ("AAPL", 185.0),
            ("GOOGL", 142.0),
            ("MSFT", 420.0),
            ("AMZN", 178.0),
            ("TSLA", 245.0),
        ];

        let mut quotes = HashMap::new();
        for (sym, price) in &symbols {
            quotes.insert(
                sym.to_string(),
                MockQuote {
                    symbol: sym.to_string(),
                    base_price: *price,
                    last: *price,
                    bid: price - 0.05,
                    ask: price + 0.05,
                    volume: 1_000_000.0,
                },
            );
        }

        let mut positions = HashMap::new();
        positions.insert(
            "AAPL".to_string(),
            Position {
                symbol: "AAPL".to_string(),
                quantity: 100.0,
                avg_price: 175.0,
                current_price: 185.0,
                market_value: 18500.0,
                unrealized_pnl: 1000.0,
                realized_pnl: 500.0,
                updated_at: None,
            },
        );
        positions.insert(
            "MSFT".to_string(),
            Position {
                symbol: "MSFT".to_string(),
                quantity: 50.0,
                avg_price: 400.0,
                current_price: 420.0,
                market_value: 21000.0,
                unrealized_pnl: 1000.0,
                realized_pnl: 200.0,
                updated_at: None,
            },
        );

        let balances = vec![
            Balance {
                currency: "USD".to_string(),
                available: 50000.0,
                reserved: 5000.0,
                total: 55000.0,
            },
        ];

        let inner = AppStateInner {
            orders: HashMap::new(),
            positions,
            balances,
            trades: Vec::new(),
            quotes,
        };

        AppState {
            inner: Arc::new(RwLock::new(inner)),
            order_update_tx,
            quote_tx,
            trade_tx,
        }
    }
}
