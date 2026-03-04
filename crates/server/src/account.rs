use std::time::{SystemTime, UNIX_EPOCH};

use prost_types::Timestamp;
use tonic::{Request, Response, Status};

use proto::account::account_service_server::AccountService;
use proto::account::{
    Account, AccountStatus, BalancesResponse, GetAccountRequest, GetBalancesRequest,
    TradeHistoryRequest, TradeHistoryResponse,
};

use crate::state::AppState;

fn now_timestamp() -> Option<Timestamp> {
    let d = SystemTime::now().duration_since(UNIX_EPOCH).ok()?;
    Some(Timestamp {
        seconds: d.as_secs() as i64,
        nanos: d.subsec_nanos() as i32,
    })
}

pub struct AccountServiceImpl {
    state: AppState,
}

impl AccountServiceImpl {
    pub fn new(state: AppState) -> Self {
        Self { state }
    }
}

#[tonic::async_trait]
impl AccountService for AccountServiceImpl {
    async fn get_account(
        &self,
        _request: Request<GetAccountRequest>,
    ) -> Result<Response<Account>, Status> {
        Ok(Response::new(Account {
            id: "acc-001".to_string(),
            name: "Demo Trading Account".to_string(),
            email: "trader@example.com".to_string(),
            status: AccountStatus::Active.into(),
            created_at: now_timestamp(),
        }))
    }

    async fn get_balances(
        &self,
        _request: Request<GetBalancesRequest>,
    ) -> Result<Response<BalancesResponse>, Status> {
        let inner = self.state.inner.read().await;
        let balances = inner.balances.clone();

        Ok(Response::new(BalancesResponse { balances }))
    }

    async fn get_trade_history(
        &self,
        request: Request<TradeHistoryRequest>,
    ) -> Result<Response<TradeHistoryResponse>, Status> {
        let req = request.into_inner();
        let inner = self.state.inner.read().await;

        let mut trades: Vec<_> = inner.trades.clone();

        if !req.symbol.is_empty() {
            trades.retain(|t| t.symbol == req.symbol);
        }

        let total_count = trades.len() as i32;

        let offset = req.offset.max(0) as usize;
        let limit = if req.limit > 0 {
            req.limit as usize
        } else {
            50
        };

        let trades = trades
            .into_iter()
            .skip(offset)
            .take(limit)
            .collect();

        Ok(Response::new(TradeHistoryResponse {
            trades,
            total_count,
        }))
    }
}
