use std::{error::Error, io, net::SocketAddr, sync::Arc, thread, time::Duration};

use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use crossbeam::queue::ArrayQueue;
use tokio::net::UdpSocket;

const AUDIO_QUEUE_CAPACITY: usize = 100;

fn record_audio(audio_queue: &Arc<ArrayQueue<Vec<u8>>>) -> Result<(), Box<dyn Error>> {
    let host = cpal::default_host();
    let device = host.default_input_device().ok_or_else(|| {
        io::Error::new(io::ErrorKind::NotFound, "no default input device available")
    })?;

    let supported_config = device.default_input_config()?;
    let sample_format = supported_config.sample_format();
    let stream_config: cpal::StreamConfig = supported_config.into();

    let error_callback = |err| eprintln!("input stream error: {err}");
    let stream = match sample_format {
        cpal::SampleFormat::F32 => {
            let queue = Arc::clone(&audio_queue);
            device.build_input_stream(
                &stream_config,
                move |data: &[f32], _| {
                    let bytes = data
                        .iter()
                        .flat_map(|sample| sample.to_le_bytes())
                        .collect();
                    let _ = queue.push(bytes);
                },
                error_callback,
            )?
        }
        cpal::SampleFormat::I16 => {
            let queue = Arc::clone(&audio_queue);
            device.build_input_stream(
                &stream_config,
                move |data: &[i16], _| {
                    let samples = data
                        .iter()
                        .map(|&sample| sample as f32 / 32_768.0)
                        .flat_map(|sample| sample.to_le_bytes())
                        .collect();
                    let _ = queue.push(samples);
                },
                error_callback,
            )?
        }
        cpal::SampleFormat::U16 => {
            let queue = Arc::clone(&audio_queue);
            device.build_input_stream(
                &stream_config,
                move |data: &[u16], _| {
                    let samples = data
                        .iter()
                        .map(|&sample| (sample as f32 - 32_768.0) / 32_768.0)
                        .flat_map(|sample| sample.to_le_bytes())
                        .collect();
                    let _ = queue.push(samples);
                },
                error_callback,
            )?
        }
    };

    stream.play()?;
    println!(
        "Recording from {} ({} channels at {} Hz)",
        device.name()?,
        stream_config.channels,
        stream_config.sample_rate.0
    );

    loop {
        thread::park();
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let audio_queue = Arc::new(ArrayQueue::<Vec<u8>>::new(AUDIO_QUEUE_CAPACITY));
    let recording_queue = Arc::clone(&audio_queue);
    thread::spawn(move || {
        if let Err(err) = record_audio(&recording_queue) {
            eprintln!("audio recording failed: {err}");
        }
    });

    let socket = UdpSocket::bind("0.0.0.0:0").await?;
    let peer_address: SocketAddr = "127.0.0.1:5000".parse()?;

    loop {
        while let Some(audio_chunk) = audio_queue.pop() {
            socket.send_to(&audio_chunk, peer_address).await?;
        }

        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}
