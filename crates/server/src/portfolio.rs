use std::time::{SystemTime, UNIX_EPOCH};

use prost_types::Timestamp;
use tonic::{Request, Response, Status};

use proto::portfolio::portfolio_service_server::PortfolioService;
use proto::portfolio::{
    GetPositionRequest, GetPositionsRequest, PortfolioSummary, PortfolioSummaryRequest, Position,
    PositionsResponse,
};

use crate::state::AppState;

fn now_timestamp() -> Option<Timestamp> {
    let d = SystemTime::now().duration_since(UNIX_EPOCH).ok()?;
    Some(Timestamp {
        seconds: d.as_secs() as i64,
        nanos: d.subsec_nanos() as i32,
    })
}

pub struct PortfolioServiceImpl {
    state: AppState,
}

impl PortfolioServiceImpl {
    pub fn new(state: AppState) -> Self {
        Self { state }
    }
}

#[tonic::async_trait]
impl PortfolioService for PortfolioServiceImpl {
    async fn get_positions(
        &self,
        _request: Request<GetPositionsRequest>,
    ) -> Result<Response<PositionsResponse>, Status> {
        let inner = self.state.inner.read().await;

        let mut positions: Vec<Position> = inner.positions.values().cloned().collect();

        // Update current prices from quotes
        for pos in &mut positions {
            if let Some(q) = inner.quotes.get(&pos.symbol) {
                pos.current_price = q.last;
                pos.market_value = pos.quantity * q.last;
                pos.unrealized_pnl = (q.last - pos.avg_price) * pos.quantity;
            }
        }

        Ok(Response::new(PositionsResponse { positions }))
    }

    async fn get_position(
        &self,
        request: Request<GetPositionRequest>,
    ) -> Result<Response<Position>, Status> {
        let req = request.into_inner();
        let inner = self.state.inner.read().await;

        let mut pos = inner
            .positions
            .get(&req.symbol)
            .ok_or_else(|| Status::not_found(format!("no position for symbol: {}", req.symbol)))?
            .clone();

        if let Some(q) = inner.quotes.get(&req.symbol) {
            pos.current_price = q.last;
            pos.market_value = pos.quantity * q.last;
            pos.unrealized_pnl = (q.last - pos.avg_price) * pos.quantity;
        }

        Ok(Response::new(pos))
    }

    async fn get_portfolio_summary(
        &self,
        _request: Request<PortfolioSummaryRequest>,
    ) -> Result<Response<PortfolioSummary>, Status> {
        let inner = self.state.inner.read().await;

        let mut total_market_value = 0.0;
        let mut total_unrealized_pnl = 0.0;
        let mut total_realized_pnl = 0.0;

        for pos in inner.positions.values() {
            let current_price = inner
                .quotes
                .get(&pos.symbol)
                .map(|q| q.last)
                .unwrap_or(pos.current_price);

            let market_value = pos.quantity * current_price;
            total_market_value += market_value;
            total_unrealized_pnl += (current_price - pos.avg_price) * pos.quantity;
            total_realized_pnl += pos.realized_pnl;
        }

        let cash = inner.balances.first().map(|b| b.available).unwrap_or(0.0);

        Ok(Response::new(PortfolioSummary {
            account_id: "default".to_string(),
            total_market_value,
            total_unrealized_pnl,
            total_realized_pnl,
            cash_balance: cash,
            total_equity: total_market_value + cash,
            positions_count: inner.positions.len() as i32,
            as_of: now_timestamp(),
        }))
    }
}
