mod account;
mod market_data;
mod matching;
mod portfolio;
mod state;
mod trading;

use tokio::sync::mpsc;
use tonic::transport::Server;

use proto::account::account_service_server::AccountServiceServer;
use proto::market_data::market_data_service_server::MarketDataServiceServer;
use proto::portfolio::portfolio_service_server::PortfolioServiceServer;
use proto::trading::order_service_server::OrderServiceServer;

use account::AccountServiceImpl;
use market_data::MarketDataServiceImpl;
use matching::{run_market_data_generator, run_matching_engine};
use portfolio::PortfolioServiceImpl;
use state::AppState;
use trading::TradingService;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let state = AppState::new();

    let (order_tx, order_rx) = mpsc::channel(256);

    // Spawn background tasks
    tokio::spawn(run_matching_engine(state.clone(), order_rx));
    tokio::spawn(run_market_data_generator(state.clone()));

    let addr = "[::1]:50051".parse()?;
    println!("gRPC Trading Server listening on {}", addr);
    println!("Services:");
    println!("  - OrderService (trading)");
    println!("  - MarketDataService (market data + streaming)");
    println!("  - PortfolioService (positions + summary)");
    println!("  - AccountService (account + balances + history)");

    Server::builder()
        .add_service(OrderServiceServer::new(TradingService::new(
            state.clone(),
            order_tx,
        )))
        .add_service(MarketDataServiceServer::new(MarketDataServiceImpl::new(
            state.clone(),
        )))
        .add_service(PortfolioServiceServer::new(PortfolioServiceImpl::new(
            state.clone(),
        )))
        .add_service(AccountServiceServer::new(AccountServiceImpl::new(state)))
        .serve(addr)
        .await?;

    Ok(())
}
