use axum::{
    extract::{
        State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    response::IntoResponse,
};
use futures_util::{
    SinkExt,
    stream::{SplitSink, StreamExt},
};
use serde::{Deserialize, Serialize};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use webrtc::{
    data_channel::{DataChannel, DataChannelEvent, RTCDataChannelInit}, peer_connection::{
        PeerConnection, PeerConnectionBuilder, PeerConnectionEventHandler, RTCConfigurationBuilder,
        RTCIceCandidateInit, RTCIceServer, RTCPeerConnectionIceEvent, RTCSessionDescription
    },
};

// 1. Implement the PeerConnectionEventHandler trait to handle events
#[derive(Clone)]
struct MyHandler {
    tx: mpsc::Sender<RTCPeerConnectionIceEvent>,
}

#[async_trait::async_trait]
impl PeerConnectionEventHandler for MyHandler {
    async fn on_ice_candidate(&self, event: RTCPeerConnectionIceEvent) {
        println!("New local ICE candidate gathered: {}", event.candidate);
        self.tx.send(event).await.ok();
    }

    async fn on_data_channel(&self, data_channel: Arc<dyn DataChannel>) {
        while let Some(event) = data_channel.poll().await {
            match event {
                DataChannelEvent::OnMessage(msg) => { match String::from_utf8(msg.data.to_vec()) {
                    Err(e) => println!(">>> Received WebRTC Message, failed to parse: {}", e),
                    Ok(msg) => println!(">>> Received WebRTC Message: {}", msg),
                } },
                _ => {}
            }
        }
    }
}

struct AppState {
    pcs: Mutex<Vec<Box<dyn PeerConnection>>>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let state = Arc::new(AppState {
        pcs: Mutex::new(Vec::new()),
    });

    // setup axum websocket server
    let app = axum::Router::new()
        .route("/ws", axum::routing::get(handle_websocket))
        .with_state(state);

    let listener = TcpListener::bind("0.0.0.0:3000").await?;

    println!("Server started on port localhost:3000");

    axum::serve(listener, app).await?;

    Ok(())
}

#[axum::debug_handler]
async fn handle_websocket(
    State(state): State<Arc<AppState>>,
    ws: WebSocketUpgrade,
) -> impl IntoResponse {
    ws.on_failed_upgrade(|error| println!("Error upgrading websocket: {}", error))
        .on_upgrade(|ws| handle_socket(ws, state))
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(tag = "type", content = "value")]
enum WebSocketMessageType {
    SdpOffer(String),
    SdpAnswer(String),
    IceCandidate(RTCIceCandidateInit),
}

async fn handle_socket(ws: WebSocket, state: Arc<AppState>) {
    let (mut ws_send, mut ws_recv) = ws.split();

    // Configure the peer connection
    let config = RTCConfigurationBuilder::default()
        .with_ice_servers(vec![RTCIceServer {
            urls: vec!["stun:stun.l.google.com:19302".to_owned()],
            ..Default::default()
        }])
        .build();

    let (tx, mut rx) = mpsc::channel::<RTCPeerConnectionIceEvent>(1);

    // Build the PeerConnection
    let pc = PeerConnectionBuilder::new()
        .with_configuration(config)
        .with_handler(Arc::new(MyHandler { tx }))
        .with_udp_addrs(vec!["0.0.0.0:0"])
        .build()
        .await
        .expect("Failed to build PeerConnection");

    let channel = pc.create_data_channel("chat", 
        Some(RTCDataChannelInit{ 
            negotiated: Some(1), 
            ..Default::default() 
        })).await.expect("Failed to open `chat` data channel");
    
    tokio::spawn(async move {
        while let Some(msg) = channel.poll().await {
            match msg {
                DataChannelEvent::OnOpen => {
                    println!("Chat channel opened!");
                },
                DataChannelEvent::OnMessage(msg) => { match String::from_utf8(msg.data.to_vec()) {
                    Err(e) => println!(">>> Received WebRTC Message, failed to parse: {}", e),
                    Ok(msg) => println!(">>> Received WebRTC Message: {}", msg),
                } },
                _ => {}
            }
        }
    });
    
    
    // state
    //     .pcs
    //     .lock()
    //     .expect("failed to lock pcs")
    //     .push(Box::new(pc));

    loop {
        tokio::select! {
            msg = ws_recv.next() => {
                if let Some(Ok(msg)) = msg {
                    on_ws_message(msg, &mut ws_send, &pc).await
                }
            }
            msg = rx.recv() => {
                if let Some(event) = msg {
                    on_rtc_peer_connection_ice_event(event, &mut ws_send).await;
                }
            }
            _ = tokio::time::sleep(Duration::from_secs(3)) => {
                println!("still open")
            }
        }
    }
}

async fn on_rtc_peer_connection_ice_event(
    event: RTCPeerConnectionIceEvent,
    ws_send: &mut SplitSink<WebSocket, Message>,
) {
    println!("Sending ICE event: {}", event.candidate);
    let message = WebSocketMessageType::IceCandidate(event.candidate.to_json().unwrap());
    let message = Message::Text(serde_json::to_string(&message).unwrap().into());

    ws_send.send(message).await.unwrap();
}

async fn on_ws_message(
    msg: Message,
    ws_send: &mut SplitSink<WebSocket, Message>,
    pc: &impl PeerConnection,
) {
    match msg {
        Message::Text(text) => {
            println!("Received text: {}", text);

            let msg: WebSocketMessageType =
                serde_json::from_str(&text).expect("Failed to parse message");

            match msg {
                WebSocketMessageType::SdpOffer(offer) => {
                    let description = match RTCSessionDescription::offer(offer) {
                        Ok(desc) => desc,
                        Err(e) => {
                            println!("Error creating offer: {}", e);
                            return;
                        }
                    };

                    println!("Setting remote description: {}", description);
                    if let Err(e) = pc.set_remote_description(description).await {
                        println!("Error setting remote description: {}", e);
                    }

                    let res = match pc.create_answer(None).await {
                        Ok(answer) => answer,
                        Err(e) => {
                            println!("Error creating answer: {}", e);
                            return;
                        }
                    };

                    println!("Setting local description: {}", res.sdp);
                    if let Err(err) = pc.set_local_description(res.clone()).await {
                        println!("Error setting local description: {}", err);
                        return;
                    }

                    let sdp_answer = WebSocketMessageType::SdpAnswer(res.sdp);
                    let message = serde_json::to_string(&sdp_answer).unwrap();

                    ws_send.send(Message::Text(message.into())).await.unwrap();
                }
                WebSocketMessageType::SdpAnswer(answer) => {
                    println!(
                        "Received SdpAnswer (client should not send those): {}",
                        answer
                    );
                }
                WebSocketMessageType::IceCandidate(candidate) => {
                    println!("Adding Ice Candidate: {}", candidate.candidate);

                    if let Err(err) = pc.add_ice_candidate(candidate).await {
                        println!("Error adding ice candidate: {}", err);
                    }
                }
            }
        }
        _ => {
            println!("Received unknown message: {:?}", msg);
        }
    }
}

// We MAY “uncleanly” close a WebSocket connection at any time by simply dropping the WebSocket, ie: Break out of the recv loop.
// However, you may also use the graceful closing protocol, in which
// peer A sends a close frame, and does not send any further messages;
// peer B responds with a close frame, and does not send any further messages;
// peer A processes the remaining messages sent by peer B, before finally
// both peers close the connection.
//
// Close Code: https://kapeli.com/cheat_sheets/WebSocket_Status_Codes.docset/Contents/Resources/Documents/index
// async fn send_close_message(mut socket: WebSocket, code: u16, reason: &str) {
//     _ = socket
//         .send(Message::Close(Some(CloseFrame {
//             code: code,
//             reason: reason.into(),
//         })))
//         .await;
// }
