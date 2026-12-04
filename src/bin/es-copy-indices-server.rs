#[allow(dead_code)]
#[path = "../backup.rs"]
mod backup;
#[allow(dead_code)]
#[path = "../conf.rs"]
mod conf;
#[path = "../endpoint_auth.rs"]
mod endpoint_auth;
#[path = "../server.rs"]
mod server;
#[path = "../server_auth.rs"]
mod server_auth;
#[path = "../server_static.rs"]
mod server_static;
#[allow(dead_code)]
#[path = "../timestamp.rs"]
mod timestamp;

#[tokio::main]
async fn main() {
    server::run().await;
}
