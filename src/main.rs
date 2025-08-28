use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use log::{error, info};
use serde::{Deserialize, Serialize};
use serialport::SerialPort;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tungstenite::protocol::Message;

// Constants (from bv20.h)
const BV20_ACCEPT_ESCROW: u8 = 172;
const BV20_ENABLE_ESCROW_MODE: u8 = 170;
const BV20_DISABLE_ESCROW_MODE: u8 = 171;
const BV20_ENABLE_ALL: u8 = 184;
const BV20_DISABLE_ALL: u8 = 185;
const ICT_RECEIVE: u8 = 0x02;
const ICT_REJECT: u8 = 0x0F;
const ICT_STACKING: u8 = 0x10;
const ICT_BILL_REJECT: u8 = 0x29;

// Denomination bits
const RS_5: u8 = 0;
const RS_10: u8 = 1;
const RS_20: u8 = 2;
const RS_50: u8 = 3;
const RS_100: u8 = 4;
const RS_200: u8 = 5;
const RS_500: u8 = 6;
const RS_2K: u8 = 7;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BillValidatorStatus {
    pub credit: u32,
    pub unstacked_credit: u32,
    pub is_running: bool,
    pub denomination_en: u8,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WebSocketMessage {
    StatusUpdate(BillValidatorStatus),
    BillAccepted { denomination: u32, value: u32 },
    BillRejected,
    Error(String),
}

pub struct BV30 {
    ser: Box<dyn SerialPort>,
    denomination_en: u8,
    credit: Arc<Mutex<u32>>,
    unstacked_credit: Arc<Mutex<u32>>,
    running: Arc<Mutex<bool>>,
    tx: broadcast::Sender<WebSocketMessage>,
}

impl BV30 {
    pub fn new(
        serial_port: &str,
        baud_rate: u32,
        denomination_en: u8,
        tx: broadcast::Sender<WebSocketMessage>,
    ) -> Result<Self> {
        let ser = serialport::new(serial_port, baud_rate)
            .timeout(Duration::from_millis(100))
            .open()?;

        Ok(Self {
            ser,
            denomination_en,
            credit: Arc::new(Mutex::new(0)),
            unstacked_credit: Arc::new(Mutex::new(0)),
            running: Arc::new(Mutex::new(true)),
            tx,
        })
    }

    pub fn write_cmd(&mut self, cmd: u8) -> Result<()> {
        self.ser.write_all(&[cmd])?;
        Ok(())
    }

    pub fn init(&mut self) -> Result<()> {
        self.write_cmd(BV20_ENABLE_ESCROW_MODE)?;
        info!("BV30: Escrow Mode Enabled");
        Ok(())
    }

    pub fn enable(&mut self) -> Result<()> {
        self.write_cmd(BV20_ENABLE_ALL)?;
        Ok(())
    }

    pub fn disable(&mut self) -> Result<()> {
        self.write_cmd(BV20_DISABLE_ALL)?;
        Ok(())
    }

    pub fn validate_escrow(&mut self) -> Result<u8> {
        self.write_cmd(BV20_ACCEPT_ESCROW)?;
        let start = Instant::now();

        while start.elapsed() < Duration::from_secs(10) {
            if let Ok(Some(byte)) = self.try_read_byte() {
                if byte == BV20_ACCEPT_ESCROW {
                    if let Ok(Some(response)) = self.try_read_byte() {
                        return Ok(response);
                    }
                }
            }
            std::thread::sleep(Duration::from_millis(10));
        }

        self.write_cmd(BV20_ENABLE_ESCROW_MODE)?;
        Ok(BV20_DISABLE_ESCROW_MODE)
    }

    fn try_read_byte(&mut self) -> Result<Option<u8>> {
        let mut buffer = [0u8; 1];
        match self.ser.read(&mut buffer) {
            Ok(1) => Ok(Some(buffer[0])),
            Ok(_) => Ok(None),
            Err(ref e) if e.kind() == std::io::ErrorKind::TimedOut => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    pub fn process_bill(&mut self, r: u8) -> Result<()> {
        info!("Received byte: 0x{:02x}", r);
        println!("Received byte: 0x{:02x}", r);
        match r {
            0x40 | 0x41 | 0x42 | 0x43 | 0x44 | 0x45 | 0x47 | 0x48 => {
                let (bit, value) = match r {
                    0x40 => (RS_5, 5),
                    0x41 => (RS_10, 10),
                    0x42 => (RS_20, 20),
                    0x43 => (RS_50, 50),
                    0x44 => (RS_100, 100),
                    0x48 => (RS_200, 200),
                    0x45 => (RS_500, 500),
                    0x47 => (RS_2K, 2000),
                    _ => unreachable!(),
                };

                if self.denomination_en & (1 << bit) != 0 {
                    let mut unstacked = self.unstacked_credit.lock().unwrap();
                    *unstacked += value;
                    drop(unstacked); // Drop the lock before await

                    self.write_cmd(ICT_RECEIVE)?;

                    // Send bill accepted message
                    let _ = self.tx.send(WebSocketMessage::BillAccepted {
                        denomination: bit as u32,
                        value,
                    });
                } else {
                    self.write_cmd(ICT_REJECT)?;
                    let _ = self.tx.send(WebSocketMessage::BillRejected);
                }
            }
            ICT_STACKING => {
                let mut credit = self.credit.lock().unwrap();
                let mut unstacked = self.unstacked_credit.lock().unwrap();
                *credit += *unstacked;
                info!("Credit accepted: ₹{}", *credit);
                *unstacked = 0;

                // Send status update
                let status = self.get_status();
                let _ = self.tx.send(WebSocketMessage::StatusUpdate(status));
            }
            ICT_BILL_REJECT => {
                info!("Bill rejected");
                let mut unstacked = self.unstacked_credit.lock().unwrap();
                *unstacked = 0;
                let _ = self.tx.send(WebSocketMessage::BillRejected);
            }
            _ => {
                self.write_cmd(ICT_REJECT)?;
                let _ = self.tx.send(WebSocketMessage::BillRejected);
            }
        }

        Ok(())
    }

    pub fn get_status(&self) -> BillValidatorStatus {
        BillValidatorStatus {
            credit: *self.credit.lock().unwrap(),
            unstacked_credit: *self.unstacked_credit.lock().unwrap(),
            is_running: *self.running.lock().unwrap(),
            denomination_en: self.denomination_en,
        }
    }

    pub fn monitor(&mut self) -> Result<()> {
        while *self.running.lock().unwrap() {
            if let Ok(Some(byte)) = self.try_read_byte() {
                self.process_bill(byte)?;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        Ok(())
    }

    pub fn stop(&self) {
        let mut running = self.running.lock().unwrap();
        *running = false;
    }
}

async fn handle_websocket_connection(
    stream: TcpStream,
    rx: broadcast::Receiver<WebSocketMessage>,
    bv_status: Arc<Mutex<BillValidatorStatus>>,
) -> Result<()> {
    let ws_stream = tokio_tungstenite::accept_async(stream).await?;
    let (mut ws_sender, mut ws_receiver) = ws_stream.split();

    // Send initial status
    let status = bv_status.lock().unwrap().clone();
    let message = Message::Text(
        serde_json::to_string(&WebSocketMessage::StatusUpdate(status)).unwrap(),
    );
    ws_sender.send(message).await?;

    let mut rx = rx.resubscribe();
    let mut interval = tokio::time::interval(Duration::from_secs(1));

    loop {
        tokio::select! {
            // Handle incoming WebSocket messages
            msg = ws_receiver.next() => {
                match msg {
                    Some(Ok(Message::Text(text))) => {
                        info!("Received WebSocket message: {}", text);
                        // Handle client commands here if needed
                    }
                    Some(Ok(Message::Close(_))) => {
                        info!("WebSocket connection closed");
                        break;
                    }
                    Some(Ok(Message::Ping(data))) => {
                        // Respond to ping with pong
                        let _ = ws_sender.send(Message::Pong(data)).await;
                    }
                    Some(Ok(Message::Pong(_))) => {
                        // Ignore pong messages
                    }
                    Some(Ok(Message::Binary(_))) => {
                        // Ignore binary messages
                    }
                    Some(Ok(_)) => {
                        // Handle any other message types if needed
                    }
                    Some(Err(e)) => {
                        error!("WebSocket error: {}", e);
                        break;
                    }
                    None => break,
                }
            }

            // Handle broadcast messages from BV30
            Ok(msg) = rx.recv() => {
                let message = Message::Text(serde_json::to_string(&msg).unwrap());
                if let Err(e) = ws_sender.send(message).await {
                    error!("Failed to send WebSocket message: {}", e);
                    break;
                }
            }

            // Periodic status updates
            _ = interval.tick() => {
                let status = bv_status.lock().unwrap().clone();
                let message = Message::Text(
                    serde_json::to_string(&WebSocketMessage::StatusUpdate(status)).unwrap()
                );
                if let Err(e) = ws_sender.send(message).await {
                    error!("Failed to send status update: {}", e);
                    break;
                }
            }
        }
    }

    Ok(())
}

fn run_bv30_monitor(
    tx: broadcast::Sender<WebSocketMessage>,
    status: Arc<Mutex<BillValidatorStatus>>,
) -> Result<()> {
    let mut bv = BV30::new("/dev/ttyUSB0", 300, 0xFF, tx)?;
    bv.init()?;
    bv.enable()?;

    // Update status in background
    let status_clone = status.clone();
    let bv_credit = bv.credit.clone();
    let bv_unstacked = bv.unstacked_credit.clone();
    let bv_running = bv.running.clone();
    let bv_denom = bv.denomination_en;

    std::thread::spawn(move || {
        loop {
            std::thread::sleep(Duration::from_secs(1));
            let mut status = status_clone.lock().unwrap();
            *status = BillValidatorStatus {
                credit: *bv_credit.lock().unwrap(),
                unstacked_credit: *bv_unstacked.lock().unwrap(),
                is_running: *bv_running.lock().unwrap(),
                denomination_en: bv_denom,
            };
        }
    });

    bv.monitor()?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::init();
    info!("Starting BV30 WebSocket server...");

    // Create broadcast channel for WebSocket messages
    let (tx, _) = broadcast::channel(100);
    let tx_clone = tx.clone();

    // Create shared status
    let status = Arc::new(Mutex::new(BillValidatorStatus {
        credit: 0,
        unstacked_credit: 0,
        is_running: true,
        denomination_en: 0xFF,
    }));

    // Start BV30 monitor in a separate thread (not async)
    let status_bv = status.clone();
    let tx_bv = tx.clone();
    std::thread::spawn(move || {
        if let Err(e) = run_bv30_monitor(tx_bv, status_bv) {
            error!("BV30 monitor error: {}", e);
        }
    });

    // Start WebSocket server
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    info!("WebSocket server listening on ws://127.0.0.1:8080");

    let status_ws = status.clone();
    while let Ok((stream, _)) = listener.accept().await {
        let rx = tx_clone.subscribe();
        let status = status_ws.clone();

        tokio::spawn(async move {
            if let Err(e) = handle_websocket_connection(stream, rx, status).await {
                error!("WebSocket connection error: {}", e);
            }
        });
    }

    Ok(())
}