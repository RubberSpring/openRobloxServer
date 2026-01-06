use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use std::sync::Arc;
use std::fs::File;
use std::io::prelude::*;
use std::path::Path;
use serde::Deserialize;

#[derive(Deserialize)]
struct Config {
    tcp_port: u16,
    udp_port: u16,
}   

async fn handle_tcp_connection(mut stream: TcpStream) {
    let mut buf = [0; 1024];
    loop {
        match stream.read(&mut buf).await {
            Ok(0) => return,
            Ok(n) => {
                println!("Read {} bytes from TCP: {:?}", n, std::str::from_utf8(&buf[..n]));
                stream.write_all(&buf[..n]).await.expect("Failed to write");
            }
            Err(e) => {
                eprintln!("Error reading from TCP stream: {}", e);
                return;
            }
        }
    }
}

async fn tcp_server() -> anyhow::Result<()> {
    let config_path = Path::new("./config.toml");
    let display = config_path.display();

    let mut config_file = match File::open(&config_path) {
        Err(why) => panic!("couldn't open {}: {}", display, why),
        Ok(config_file) => config_file,
    };

    let mut config_data = String::new();
    match config_file.read_to_string(&mut config_data) {
        Err(why) => panic!("couldn't read {}: {}", display, why),
        Ok(_) => (),
    }

    let config: Config = toml::from_str(&config_data).unwrap();

    let server_addr = format!("127.0.0.1:{}", config.tcp_port);
    let listener = TcpListener::bind(server_addr).await?;
    println!("TCP server listening on 127.0.0.1:{}", config.tcp_port);

    loop {
        let (stream, addr) = listener.accept().await?;
        println!("New TCP connection from {}", addr);   
        tokio::spawn(handle_tcp_connection(stream));
    }
}

async fn udp_server() -> anyhow::Result<()> {
    let config_path = Path::new("./config.toml");
    let display = config_path.display();

    let mut config_file = match File::open(&config_path) {
        Err(why) => panic!("couldn't open {}: {}", display, why),
        Ok(config_file) => config_file,
    };

    let mut config_data = String::new();
    match config_file.read_to_string(&mut config_data) {
        Err(why) => panic!("couldn't read {}: {}", display, why),
        Ok(_) => (),
    }

    let config: Config = toml::from_str(&config_data).unwrap();

    let server_addr = format!("127.0.0.1:{}", config.udp_port);
    let socket = Arc::new(UdpSocket::bind(server_addr).await?);
    println!("UDP server listening on 127.0.0.1:{}", config.udp_port);

    loop {
        let socket_clone = Arc::clone(&socket);
        
        tokio::spawn(async move {
            let mut buf = [0; 1024];
            match socket_clone.recv_from(&mut buf).await {
                Ok((amt, src)) => {
                    let buf = &buf[..amt];
                    println!("Received {} bytes from {}", amt, src);

                    if let Err(e) = socket_clone.send_to(buf, src).await {
                        eprintln!("Failed to send response: {}", e);
                    }
                },
                Err(e) => {
                    eprintln!("Failed to receive data: {}", e);
                }
            }
        });
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let tcp_handle = tokio::spawn(tcp_server());
    let udp_handle = tokio::spawn(udp_server());

    tcp_handle.await??;
    udp_handle.await??;

    Ok(())
}
