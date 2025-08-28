use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;
use futures_util::{StreamExt, SinkExt};
use std::sync::Arc;
use tokio::sync::Mutex;
// use serialport::SerialPort;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // ---- Serial Port ----
    let port_name = "/dev/ttyUSB0"; // change if different
    let baud_rate = 9600;
    let serial_port = serialport::new(port_name, baud_rate)
        .timeout(std::time::Duration::from_millis(10))
        .open()?;  

    let serial_port = Arc::new(Mutex::new(serial_port));
    println!("Connected to BV30 on {}", port_name);

    // ---- WebSocket ----
    let listener = TcpListener::bind("127.0.0.1:9001").await?;
    println!("WebSocket server running at ws://127.0.0.1:9001");

    while let Ok((stream, _)) = listener.accept().await {
        let serial_port = serial_port.clone();

        tokio::spawn(async move {
            let ws_stream = accept_async(stream).await.unwrap();
            let (mut write, mut read) = ws_stream.split();

            // Task: WebSocket -> Serial
            let serial_write = serial_port.clone();
            tokio::spawn(async move {
                while let Some(Ok(msg)) = read.next().await {
                    if let Message::Text(text) = msg {
                        let mut port = serial_write.lock().await;
                        let _ = port.write_all(text.as_bytes());
                        println!("Sent to BV30: {}", text);
                    }
                }
            });

            // Task: Serial -> WebSocket
            let mut buf = [0u8; 1024];
            loop {
                let mut port = serial_port.lock().await;
                match port.read(&mut buf) {
                    Ok(n) if n > 0 => {
                        let data = String::from_utf8_lossy(&buf[..n]).to_string();
                        println!("Received from BV30: {:?}", data);
                        let _ = write.send(Message::Text(data.into())).await;


                    }
                    _ => {
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    }
                }
            }
        });
    }

    Ok(())
}
