use prost_types::Timestamp;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;

use proto::account::TradeRecord;
use proto::market_data::Quote;
use proto::trading::{Order, OrderStatus, OrderType, OrderUpdate, Side};

use crate::state::AppState;

fn now_timestamp() -> Option<Timestamp> {
    let d = SystemTime::now().duration_since(UNIX_EPOCH).ok()?;
    Some(Timestamp {
        seconds: d.as_secs() as i64,
        nanos: d.subsec_nanos() as i32,
    })
}

pub async fn run_matching_engine(state: AppState, mut order_rx: mpsc::Receiver<Order>) {
    while let Some(order) = order_rx.recv().await {
        process_order(&state, order).await;
    }
}

async fn process_order(state: &AppState, mut order: Order) {
    let fill_price = {
        let inner = state.inner.read().await;
        let quote = match inner.quotes.get(&order.symbol) {
            Some(q) => q,
            None => {
                order.status = OrderStatus::Rejected.into();
                let mut inner = state.inner.write().await;
                inner.orders.insert(order.id.clone(), order.clone());
                let _ = state.order_update_tx.send(OrderUpdate {
                    order: Some(order),
                    event: "rejected".to_string(),
                    timestamp: now_timestamp(),
                });
                return;
            }
        };

        match OrderType::try_from(order.order_type).unwrap_or(OrderType::Unspecified) {
            OrderType::Market => {
                if Side::try_from(order.side) == Ok(Side::Buy) {
                    Some(quote.ask)
                } else {
                    Some(quote.bid)
                }
            }
            OrderType::Limit => {
                let price = order.price;
                if Side::try_from(order.side) == Ok(Side::Buy) && price >= quote.ask {
                    Some(quote.ask)
                } else if Side::try_from(order.side) == Ok(Side::Sell) && price <= quote.bid {
                    Some(quote.bid)
                } else {
                    None // remains open
                }
            }
            _ => None,
        }
    };

    if let Some(price) = fill_price {
        order.status = OrderStatus::Filled.into();
        order.filled_quantity = order.quantity;
        order.avg_fill_price = price;
        order.updated_at = now_timestamp();

        let trade = TradeRecord {
            id: uuid::Uuid::new_v4().to_string(),
            order_id: order.id.clone(),
            symbol: order.symbol.clone(),
            side: if Side::try_from(order.side) == Ok(Side::Buy) {
                "BUY".to_string()
            } else {
                "SELL".to_string()
            },
            price,
            quantity: order.quantity,
            total: price * order.quantity,
            fee_currency: "USD".to_string(),
            fee: price * order.quantity * 0.001,
            executed_at: now_timestamp(),
        };

        {
            let mut inner = state.inner.write().await;
            inner.orders.insert(order.id.clone(), order.clone());
            inner.trades.push(trade);

            // Update position
            let is_buy = Side::try_from(order.side) == Ok(Side::Buy);
            let pos = inner
                .positions
                .entry(order.symbol.clone())
                .or_insert_with(|| proto::portfolio::Position {
                    symbol: order.symbol.clone(),
                    quantity: 0.0,
                    avg_price: 0.0,
                    current_price: price,
                    market_value: 0.0,
                    unrealized_pnl: 0.0,
                    realized_pnl: 0.0,
                    updated_at: now_timestamp(),
                });

            if is_buy {
                let total_cost = pos.avg_price * pos.quantity + price * order.quantity;
                pos.quantity += order.quantity;
                if pos.quantity > 0.0 {
                    pos.avg_price = total_cost / pos.quantity;
                }
            } else {
                pos.realized_pnl += (price - pos.avg_price) * order.quantity;
                pos.quantity -= order.quantity;
            }
            pos.current_price = price;
            pos.market_value = pos.quantity * price;
            pos.unrealized_pnl = (price - pos.avg_price) * pos.quantity;
            pos.updated_at = now_timestamp();

            // Update balance
            if let Some(bal) = inner.balances.first_mut() {
                let cost = price * order.quantity;
                if is_buy {
                    bal.available -= cost;
                } else {
                    bal.available += cost;
                }
                bal.total = bal.available + bal.reserved;
            }
        }

        let _ = state.order_update_tx.send(OrderUpdate {
            order: Some(order),
            event: "filled".to_string(),
            timestamp: now_timestamp(),
        });
    } else {
        order.status = OrderStatus::Open.into();
        order.updated_at = now_timestamp();
        let mut inner = state.inner.write().await;
        inner.orders.insert(order.id.clone(), order.clone());
        let _ = state.order_update_tx.send(OrderUpdate {
            order: Some(order),
            event: "open".to_string(),
            timestamp: now_timestamp(),
        });
    }
}

pub async fn run_market_data_generator(state: AppState) {
    let mut rng = StdRng::from_entropy();
    let mut interval = tokio::time::interval(tokio::time::Duration::from_millis(500));

    loop {
        interval.tick().await;

        let symbols: Vec<String> = {
            let inner = state.inner.read().await;
            inner.quotes.keys().cloned().collect()
        };

        for symbol in &symbols {
            let pct_change: f64 = rng.gen_range(-0.002..0.002);

            let quote = {
                let mut inner = state.inner.write().await;
                if let Some(q) = inner.quotes.get_mut(symbol) {
                    q.last *= 1.0 + pct_change;
                    let spread = q.last * 0.0005;
                    q.bid = q.last - spread;
                    q.ask = q.last + spread;
                    q.volume += rng.gen_range(100.0..1000.0);

                    Quote {
                        symbol: q.symbol.clone(),
                        bid: q.bid,
                        ask: q.ask,
                        last: q.last,
                        volume: q.volume,
                        change: q.last - q.base_price,
                        change_percent: (q.last - q.base_price) / q.base_price * 100.0,
                        timestamp: now_timestamp(),
                    }
                } else {
                    continue;
                }
            };

            let _ = state.quote_tx.send(quote.clone());

            // Generate a random trade ~30% of the time
            if rng.gen_bool(0.3) {
                let trade = proto::market_data::Trade {
                    id: uuid::Uuid::new_v4().to_string(),
                    symbol: symbol.clone(),
                    price: quote.last,
                    quantity: rng.gen_range(1.0..500.0),
                    side: if rng.gen_bool(0.5) {
                        "BUY".to_string()
                    } else {
                        "SELL".to_string()
                    },
                    timestamp: now_timestamp(),
                };
                let _ = state.trade_tx.send(trade);
            }

            // Also try to fill any open limit orders
            try_fill_limit_orders(&state).await;
        }
    }
}

async fn try_fill_limit_orders(state: &AppState) {
    let mut fills = Vec::new();

    {
        let inner = state.inner.read().await;
        for order in inner.orders.values() {
            if OrderStatus::try_from(order.status) != Ok(OrderStatus::Open) {
                continue;
            }
            if let Some(quote) = inner.quotes.get(&order.symbol) {
                let should_fill = if Side::try_from(order.side) == Ok(Side::Buy) {
                    order.price >= quote.ask
                } else {
                    order.price <= quote.bid
                };
                if should_fill {
                    fills.push(order.clone());
                }
            }
        }
    }

    for order in fills {
        let fill_price = {
            let inner = state.inner.read().await;
            if let Some(q) = inner.quotes.get(&order.symbol) {
                if Side::try_from(order.side) == Ok(Side::Buy) {
                    q.ask
                } else {
                    q.bid
                }
            } else {
                continue;
            }
        };

        let mut filled = order.clone();
        filled.status = OrderStatus::Filled.into();
        filled.filled_quantity = filled.quantity;
        filled.avg_fill_price = fill_price;
        filled.updated_at = now_timestamp();

        let trade = TradeRecord {
            id: uuid::Uuid::new_v4().to_string(),
            order_id: filled.id.clone(),
            symbol: filled.symbol.clone(),
            side: if Side::try_from(filled.side) == Ok(Side::Buy) {
                "BUY".to_string()
            } else {
                "SELL".to_string()
            },
            price: fill_price,
            quantity: filled.quantity,
            total: fill_price * filled.quantity,
            fee_currency: "USD".to_string(),
            fee: fill_price * filled.quantity * 0.001,
            executed_at: now_timestamp(),
        };

        let mut inner = state.inner.write().await;
        inner.orders.insert(filled.id.clone(), filled.clone());
        inner.trades.push(trade);

        let _ = state.order_update_tx.send(OrderUpdate {
            order: Some(filled),
            event: "filled".to_string(),
            timestamp: now_timestamp(),
        });
    }
}
