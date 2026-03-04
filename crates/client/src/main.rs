use tokio_stream::StreamExt;

use proto::account::account_service_client::AccountServiceClient;
use proto::account::{GetAccountRequest, GetBalancesRequest, TradeHistoryRequest};
use proto::market_data::market_data_service_client::MarketDataServiceClient;
use proto::market_data::{OrderBookRequest, QuoteRequest, StreamQuotesRequest};
use proto::portfolio::portfolio_service_client::PortfolioServiceClient;
use proto::portfolio::{GetPositionsRequest, PortfolioSummaryRequest};
use proto::trading::order_service_client::OrderServiceClient;
use proto::trading::{OrderType, Side, StreamOrdersRequest, SubmitOrderRequest};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = "http://[::1]:50051";

    println!("=== gRPC Trading Client ===\n");
    println!("Connecting to {}...\n", addr);

    let mut trading = OrderServiceClient::connect(addr).await?;
    let mut market = MarketDataServiceClient::connect(addr).await?;
    let mut portfolio = PortfolioServiceClient::connect(addr).await?;
    let mut account = AccountServiceClient::connect(addr).await?;

    // --- Account Info ---
    println!("--- Account Info ---");
    let acct = account
        .get_account(GetAccountRequest {
            account_id: "acc-001".to_string(),
        })
        .await?
        .into_inner();
    println!("  Account: {} ({})", acct.name, acct.id);
    println!("  Email: {}", acct.email);
    println!("  Status: {}\n", acct.status);

    // --- Balances ---
    println!("--- Balances ---");
    let balances = account
        .get_balances(GetBalancesRequest {
            account_id: "acc-001".to_string(),
        })
        .await?
        .into_inner();
    for bal in &balances.balances {
        println!(
            "  {}: available={:.2}, reserved={:.2}, total={:.2}",
            bal.currency, bal.available, bal.reserved, bal.total
        );
    }
    println!();

    // --- Get Quotes ---
    println!("--- Market Quotes ---");
    for symbol in &["AAPL", "GOOGL", "MSFT", "AMZN", "TSLA"] {
        let quote = market
            .get_quote(QuoteRequest {
                symbol: symbol.to_string(),
            })
            .await?
            .into_inner();
        println!(
            "  {} | bid={:.2} ask={:.2} last={:.2} vol={:.0} chg={:.2}%",
            quote.symbol, quote.bid, quote.ask, quote.last, quote.volume, quote.change_percent
        );
    }
    println!();

    // --- Portfolio ---
    println!("--- Current Positions ---");
    let positions = portfolio
        .get_positions(GetPositionsRequest {
            account_id: "acc-001".to_string(),
        })
        .await?
        .into_inner();
    for pos in &positions.positions {
        println!(
            "  {} | qty={:.0} avg={:.2} cur={:.2} mkt_val={:.2} unrealized={:.2}",
            pos.symbol, pos.quantity, pos.avg_price, pos.current_price, pos.market_value,
            pos.unrealized_pnl
        );
    }
    println!();

    let summary = portfolio
        .get_portfolio_summary(PortfolioSummaryRequest {
            account_id: "acc-001".to_string(),
        })
        .await?
        .into_inner();
    println!("--- Portfolio Summary ---");
    println!("  Market Value: ${:.2}", summary.total_market_value);
    println!("  Unrealized PnL: ${:.2}", summary.total_unrealized_pnl);
    println!("  Cash: ${:.2}", summary.cash_balance);
    println!("  Total Equity: ${:.2}", summary.total_equity);
    println!("  Positions: {}\n", summary.positions_count);

    // --- Submit Orders ---
    println!("--- Submitting Orders ---");

    // Market buy
    let resp = trading
        .submit_order(SubmitOrderRequest {
            symbol: "AAPL".to_string(),
            side: Side::Buy.into(),
            order_type: OrderType::Market.into(),
            quantity: 10.0,
            price: 0.0,
            account_id: "acc-001".to_string(),
        })
        .await?
        .into_inner();
    if let Some(order) = &resp.order {
        println!(
            "  Market BUY AAPL x10 -> id={} status={} fill_price={:.2}",
            order.id, order.status, order.avg_fill_price
        );
    }

    // Market sell
    let resp = trading
        .submit_order(SubmitOrderRequest {
            symbol: "TSLA".to_string(),
            side: Side::Sell.into(),
            order_type: OrderType::Market.into(),
            quantity: 5.0,
            price: 0.0,
            account_id: "acc-001".to_string(),
        })
        .await?
        .into_inner();
    if let Some(order) = &resp.order {
        println!(
            "  Market SELL TSLA x5 -> id={} status={} fill_price={:.2}",
            order.id, order.status, order.avg_fill_price
        );
    }

    // Limit buy (may stay open if price is below ask)
    let resp = trading
        .submit_order(SubmitOrderRequest {
            symbol: "GOOGL".to_string(),
            side: Side::Buy.into(),
            order_type: OrderType::Limit.into(),
            quantity: 25.0,
            price: 130.0,
            account_id: "acc-001".to_string(),
        })
        .await?
        .into_inner();
    if let Some(order) = &resp.order {
        println!(
            "  Limit BUY GOOGL x25 @130 -> id={} status={}",
            order.id, order.status
        );
    }
    println!();

    // --- Order Book ---
    println!("--- Order Book (AAPL, depth=5) ---");
    let book = market
        .get_order_book(OrderBookRequest {
            symbol: "AAPL".to_string(),
            depth: 5,
        })
        .await?
        .into_inner();
    println!("  Bids:");
    for lvl in &book.bids {
        println!(
            "    {:.2} x {:.0} ({} orders)",
            lvl.price, lvl.quantity, lvl.order_count
        );
    }
    println!("  Asks:");
    for lvl in &book.asks {
        println!(
            "    {:.2} x {:.0} ({} orders)",
            lvl.price, lvl.quantity, lvl.order_count
        );
    }
    println!();

    // --- Stream Market Data (3 seconds) ---
    println!("--- Streaming Quotes (3 seconds) ---");
    let mut stream = market
        .stream_quotes(StreamQuotesRequest {
            symbols: vec!["AAPL".to_string(), "TSLA".to_string()],
        })
        .await?
        .into_inner();

    let timeout = tokio::time::sleep(tokio::time::Duration::from_secs(3));
    tokio::pin!(timeout);

    loop {
        tokio::select! {
            _ = &mut timeout => {
                println!("  (stream timeout)\n");
                break;
            }
            msg = stream.next() => {
                match msg {
                    Some(Ok(quote)) => {
                        println!(
                            "  [QUOTE] {} last={:.2} bid={:.2} ask={:.2}",
                            quote.symbol, quote.last, quote.bid, quote.ask
                        );
                    }
                    Some(Err(e)) => {
                        println!("  Stream error: {}", e);
                        break;
                    }
                    None => break,
                }
            }
        }
    }

    // --- Stream Order Updates (3 seconds) ---
    println!("--- Streaming Order Updates (submitting order + waiting 3s) ---");
    let mut order_stream = trading
        .stream_order_updates(StreamOrdersRequest {
            account_id: "acc-001".to_string(),
        })
        .await?
        .into_inner();

    // Submit another order to generate an update
    let _resp = trading
        .submit_order(SubmitOrderRequest {
            symbol: "MSFT".to_string(),
            side: Side::Buy.into(),
            order_type: OrderType::Market.into(),
            quantity: 3.0,
            price: 0.0,
            account_id: "acc-001".to_string(),
        })
        .await?;

    let timeout2 = tokio::time::sleep(tokio::time::Duration::from_secs(3));
    tokio::pin!(timeout2);

    loop {
        tokio::select! {
            _ = &mut timeout2 => {
                println!("  (stream timeout)\n");
                break;
            }
            msg = order_stream.next() => {
                match msg {
                    Some(Ok(update)) => {
                        if let Some(order) = &update.order {
                            println!(
                                "  [ORDER] {} {} {} status={} event={}",
                                order.symbol,
                                if order.side == Side::Buy as i32 { "BUY" } else { "SELL" },
                                order.quantity,
                                order.status,
                                update.event
                            );
                        }
                    }
                    Some(Err(e)) => {
                        println!("  Stream error: {}", e);
                        break;
                    }
                    None => break,
                }
            }
        }
    }

    // --- Trade History ---
    println!("--- Trade History ---");
    let history = account
        .get_trade_history(TradeHistoryRequest {
            account_id: "acc-001".to_string(),
            symbol: String::new(),
            limit: 10,
            offset: 0,
        })
        .await?
        .into_inner();
    println!("  Total trades: {}", history.total_count);
    for trade in &history.trades {
        println!(
            "  {} {} {} x{:.0} @{:.2} = ${:.2}",
            trade.symbol, trade.side, trade.order_id, trade.quantity, trade.price, trade.total
        );
    }
    println!();

    // --- Updated Portfolio ---
    println!("--- Updated Portfolio Summary ---");
    let summary = portfolio
        .get_portfolio_summary(PortfolioSummaryRequest {
            account_id: "acc-001".to_string(),
        })
        .await?
        .into_inner();
    println!("  Market Value: ${:.2}", summary.total_market_value);
    println!("  Unrealized PnL: ${:.2}", summary.total_unrealized_pnl);
    println!("  Cash: ${:.2}", summary.cash_balance);
    println!("  Total Equity: ${:.2}", summary.total_equity);
    println!("  Positions: {}", summary.positions_count);

    println!("\n=== Done ===");
    Ok(())
}
