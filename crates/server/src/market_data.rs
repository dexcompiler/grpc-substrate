use std::pin::Pin;
use std::time::{SystemTime, UNIX_EPOCH};

use prost_types::Timestamp;
use rand::Rng;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::Stream;
use tonic::{Request, Response, Status};

use proto::market_data::market_data_service_server::MarketDataService;
use proto::market_data::{
    OrderBook, OrderBookRequest, PriceLevel, Quote, QuoteRequest, StreamQuotesRequest,
    StreamTradesRequest, Trade,
};

use crate::state::AppState;

fn now_timestamp() -> Option<Timestamp> {
    let d = SystemTime::now().duration_since(UNIX_EPOCH).ok()?;
    Some(Timestamp {
        seconds: d.as_secs() as i64,
        nanos: d.subsec_nanos() as i32,
    })
}

pub struct MarketDataServiceImpl {
    state: AppState,
}

impl MarketDataServiceImpl {
    pub fn new(state: AppState) -> Self {
        Self { state }
    }
}

type QuoteStream = Pin<Box<dyn Stream<Item = Result<Quote, Status>> + Send>>;
type TradeStream = Pin<Box<dyn Stream<Item = Result<Trade, Status>> + Send>>;
type OrderBookStream = Pin<Box<dyn Stream<Item = Result<OrderBook, Status>> + Send>>;

#[tonic::async_trait]
impl MarketDataService for MarketDataServiceImpl {
    type StreamQuotesStream = QuoteStream;
    type StreamTradesStream = TradeStream;
    type StreamOrderBookStream = OrderBookStream;

    async fn get_quote(
        &self,
        request: Request<QuoteRequest>,
    ) -> Result<Response<Quote>, Status> {
        let symbol = request.into_inner().symbol;

        let inner = self.state.inner.read().await;
        let q = inner
            .quotes
            .get(&symbol)
            .ok_or_else(|| Status::not_found(format!("unknown symbol: {}", symbol)))?;

        Ok(Response::new(Quote {
            symbol: q.symbol.clone(),
            bid: q.bid,
            ask: q.ask,
            last: q.last,
            volume: q.volume,
            change: q.last - q.base_price,
            change_percent: (q.last - q.base_price) / q.base_price * 100.0,
            timestamp: now_timestamp(),
        }))
    }

    async fn stream_quotes(
        &self,
        request: Request<StreamQuotesRequest>,
    ) -> Result<Response<Self::StreamQuotesStream>, Status> {
        let symbols: Vec<String> = request.into_inner().symbols;
        let mut rx = self.state.quote_tx.subscribe();
        let (tx, stream_rx) = mpsc::channel(128);

        tokio::spawn(async move {
            while let Ok(quote) = rx.recv().await {
                if symbols.is_empty() || symbols.contains(&quote.symbol) {
                    if tx.send(Ok(quote)).await.is_err() {
                        break;
                    }
                }
            }
        });

        let stream = ReceiverStream::new(stream_rx);
        Ok(Response::new(Box::pin(stream) as Self::StreamQuotesStream))
    }

    async fn stream_trades(
        &self,
        request: Request<StreamTradesRequest>,
    ) -> Result<Response<Self::StreamTradesStream>, Status> {
        let symbols: Vec<String> = request.into_inner().symbols;
        let mut rx = self.state.trade_tx.subscribe();
        let (tx, stream_rx) = mpsc::channel(128);

        tokio::spawn(async move {
            while let Ok(trade) = rx.recv().await {
                if symbols.is_empty() || symbols.contains(&trade.symbol) {
                    if tx.send(Ok(trade)).await.is_err() {
                        break;
                    }
                }
            }
        });

        let stream = ReceiverStream::new(stream_rx);
        Ok(Response::new(Box::pin(stream) as Self::StreamTradesStream))
    }

    async fn get_order_book(
        &self,
        request: Request<OrderBookRequest>,
    ) -> Result<Response<OrderBook>, Status> {
        let req = request.into_inner();
        let depth = if req.depth > 0 { req.depth } else { 10 };

        let inner = self.state.inner.read().await;
        let q = inner
            .quotes
            .get(&req.symbol)
            .ok_or_else(|| Status::not_found(format!("unknown symbol: {}", req.symbol)))?;

        let book = generate_order_book(&req.symbol, q.bid, q.ask, depth);
        Ok(Response::new(book))
    }

    async fn stream_order_book(
        &self,
        request: Request<OrderBookRequest>,
    ) -> Result<Response<Self::StreamOrderBookStream>, Status> {
        let req = request.into_inner();
        let symbol = req.symbol;
        let depth = if req.depth > 0 { req.depth } else { 10 };
        let state = self.state.clone();
        let (tx, stream_rx) = mpsc::channel(128);

        tokio::spawn(async move {
            let mut rx = state.quote_tx.subscribe();
            while let Ok(quote) = rx.recv().await {
                if quote.symbol == symbol {
                    let book = generate_order_book(&symbol, quote.bid, quote.ask, depth);
                    if tx.send(Ok(book)).await.is_err() {
                        break;
                    }
                }
            }
        });

        let stream = ReceiverStream::new(stream_rx);
        Ok(Response::new(
            Box::pin(stream) as Self::StreamOrderBookStream
        ))
    }
}

fn generate_order_book(symbol: &str, bid: f64, ask: f64, depth: i32) -> OrderBook {
    let mut rng = rand::thread_rng();
    let tick = (ask - bid) / 2.0;

    let mut bids = Vec::new();
    let mut asks = Vec::new();

    for i in 0..depth {
        bids.push(PriceLevel {
            price: bid - tick * i as f64,
            quantity: rng.gen_range(10.0..500.0),
            order_count: rng.gen_range(1..20),
        });
        asks.push(PriceLevel {
            price: ask + tick * i as f64,
            quantity: rng.gen_range(10.0..500.0),
            order_count: rng.gen_range(1..20),
        });
    }

    OrderBook {
        symbol: symbol.to_string(),
        bids,
        asks,
        timestamp: now_timestamp(),
    }
}
