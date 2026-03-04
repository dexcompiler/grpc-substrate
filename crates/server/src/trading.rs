use std::pin::Pin;
use std::time::{SystemTime, UNIX_EPOCH};

use prost_types::Timestamp;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::Stream;
use tonic::{Request, Response, Status};

use proto::trading::order_service_server::OrderService;
use proto::trading::{
    CancelOrderRequest, GetOrderRequest, ModifyOrderRequest, Order, OrderResponse, OrderStatus,
    OrderType, OrderUpdate, StreamOrdersRequest, SubmitOrderRequest,
};

use crate::state::AppState;

fn now_timestamp() -> Option<Timestamp> {
    let d = SystemTime::now().duration_since(UNIX_EPOCH).ok()?;
    Some(Timestamp {
        seconds: d.as_secs() as i64,
        nanos: d.subsec_nanos() as i32,
    })
}

pub struct TradingService {
    state: AppState,
    order_tx: mpsc::Sender<Order>,
}

impl TradingService {
    pub fn new(state: AppState, order_tx: mpsc::Sender<Order>) -> Self {
        Self { state, order_tx }
    }
}

type OrderUpdateStream = Pin<Box<dyn Stream<Item = Result<OrderUpdate, Status>> + Send>>;

#[tonic::async_trait]
impl OrderService for TradingService {
    type StreamOrderUpdatesStream = OrderUpdateStream;

    async fn submit_order(
        &self,
        request: Request<SubmitOrderRequest>,
    ) -> Result<Response<OrderResponse>, Status> {
        let req = request.into_inner();

        if req.symbol.is_empty() {
            return Err(Status::invalid_argument("symbol is required"));
        }
        if req.quantity <= 0.0 {
            return Err(Status::invalid_argument("quantity must be positive"));
        }
        if OrderType::try_from(req.order_type) == Ok(OrderType::Limit) && req.price <= 0.0 {
            return Err(Status::invalid_argument(
                "price must be positive for limit orders",
            ));
        }

        let order = Order {
            id: uuid::Uuid::new_v4().to_string(),
            symbol: req.symbol,
            side: req.side,
            order_type: req.order_type,
            quantity: req.quantity,
            price: req.price,
            filled_quantity: 0.0,
            avg_fill_price: 0.0,
            status: OrderStatus::Pending.into(),
            account_id: req.account_id,
            created_at: now_timestamp(),
            updated_at: now_timestamp(),
        };

        {
            let mut inner = self.state.inner.write().await;
            inner.orders.insert(order.id.clone(), order.clone());
        }

        self.order_tx
            .send(order.clone())
            .await
            .map_err(|_| Status::internal("matching engine unavailable"))?;

        // Wait briefly for the matching engine to process
        tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;

        let final_order = {
            let inner = self.state.inner.read().await;
            inner.orders.get(&order.id).cloned().unwrap_or(order)
        };

        Ok(Response::new(OrderResponse {
            order: Some(final_order),
        }))
    }

    async fn cancel_order(
        &self,
        request: Request<CancelOrderRequest>,
    ) -> Result<Response<OrderResponse>, Status> {
        let req = request.into_inner();

        let mut inner = self.state.inner.write().await;
        let order = inner
            .orders
            .get_mut(&req.order_id)
            .ok_or_else(|| Status::not_found("order not found"))?;

        let status = OrderStatus::try_from(order.status).unwrap_or(OrderStatus::Unspecified);
        if status != OrderStatus::Open && status != OrderStatus::Pending {
            return Err(Status::failed_precondition(
                "only open or pending orders can be cancelled",
            ));
        }

        order.status = OrderStatus::Cancelled.into();
        order.updated_at = now_timestamp();
        let order = order.clone();

        let _ = self.state.order_update_tx.send(OrderUpdate {
            order: Some(order.clone()),
            event: "cancelled".to_string(),
            timestamp: now_timestamp(),
        });

        Ok(Response::new(OrderResponse { order: Some(order) }))
    }

    async fn modify_order(
        &self,
        request: Request<ModifyOrderRequest>,
    ) -> Result<Response<OrderResponse>, Status> {
        let req = request.into_inner();

        let mut inner = self.state.inner.write().await;
        let order = inner
            .orders
            .get_mut(&req.order_id)
            .ok_or_else(|| Status::not_found("order not found"))?;

        let status = OrderStatus::try_from(order.status).unwrap_or(OrderStatus::Unspecified);
        if status != OrderStatus::Open {
            return Err(Status::failed_precondition(
                "only open orders can be modified",
            ));
        }

        if req.quantity > 0.0 {
            order.quantity = req.quantity;
        }
        if req.price > 0.0 {
            order.price = req.price;
        }
        order.updated_at = now_timestamp();
        let order = order.clone();

        let _ = self.state.order_update_tx.send(OrderUpdate {
            order: Some(order.clone()),
            event: "modified".to_string(),
            timestamp: now_timestamp(),
        });

        Ok(Response::new(OrderResponse { order: Some(order) }))
    }

    async fn get_order(
        &self,
        request: Request<GetOrderRequest>,
    ) -> Result<Response<OrderResponse>, Status> {
        let req = request.into_inner();

        let inner = self.state.inner.read().await;
        let order = inner
            .orders
            .get(&req.order_id)
            .ok_or_else(|| Status::not_found("order not found"))?
            .clone();

        Ok(Response::new(OrderResponse { order: Some(order) }))
    }

    async fn stream_order_updates(
        &self,
        request: Request<StreamOrdersRequest>,
    ) -> Result<Response<Self::StreamOrderUpdatesStream>, Status> {
        let req = request.into_inner();
        let account_id = req.account_id;
        let mut rx = self.state.order_update_tx.subscribe();

        let (tx, stream_rx) = mpsc::channel(128);

        tokio::spawn(async move {
            while let Ok(update) = rx.recv().await {
                let matches = account_id.is_empty()
                    || update
                        .order
                        .as_ref()
                        .map_or(false, |o| o.account_id == account_id);
                if matches {
                    if tx.send(Ok(update)).await.is_err() {
                        break;
                    }
                }
            }
        });

        let stream = ReceiverStream::new(stream_rx);
        Ok(Response::new(Box::pin(stream) as Self::StreamOrderUpdatesStream))
    }
}
