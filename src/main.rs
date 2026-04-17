use std::{collections::HashMap, convert::Infallible, sync::Arc};

use log::{debug, info};
use tokio::sync::{Mutex, mpsc};
use tungstenite::connect;
use url::Url;
use warp::{Filter, ws::Message, reject::Rejection};

mod handlers;
mod ws;
mod workers;
mod models;

static BINANCE_WS_API: &str = "wss://stream.binance.com:9443";

#[derive(Debug, Clone)]
pub struct Client {
    pub client_id: String,
    pub sender: Option<mpsc::UnboundedSender<std::result::Result<Message, warp::Error>>>
}


type Clients = Arc<Mutex<HashMap<String, Client>>>;
type Result<T> = std::result::Result<T, Rejection>;

#[tokio::main]
async fn main() {
    log4rs::init_file("log_config.yaml", Default::default()).unwrap();
    let clients: Clients = Arc::new(Mutex::new(HashMap::new()));

    info!("Configuring websocket route");
    let ws_route = warp::path("ws")
    .and(warp::ws())
    .and(with_clients(clients.clone()))
    .and_then(handlers::ws_handler);

    let routes = ws_route.with(warp::cors().allow_any_origin());

    // let binance_url = format!("{}/stream?streams=ethbtc@depth5@100ms/bnbeth@depth5@100ms", BINANCE_WS_API);
    let binance_url = format!("{}/stream?streams=ethbtc@depth5@100ms/bnbeth@depth5@100ms/bnbbtc@depth5@100ms", BINANCE_WS_API);
    // println!("{}", binance_url);
    let (mut socket, response) = connect(Url::parse(&binance_url).unwrap()).expect("Can't connect.");
    
    info!("Connected to binance stream.");
    debug!("HTTP status code: {}", response.status());
    debug!("Response headers:");
    for (ref header, header_value) in response.headers() {
        debug!("- {}: {:?}", header, header_value);
    }

    info!("Starting update loop");
    tokio::task::spawn(async move {
        workers::main_worker(clients.clone(), socket).await;
    });
    info!("Starting server");
    warp::serve(routes).run(([127, 0, 0, 1], 8000)).await;
}

fn with_clients(clients: Clients) -> impl Filter<Extract = (Clients,), Error = Infallible> + Clone {
    warp::any().map(move || clients.clone())
}
