//! Sound levels for the LED ring of Alice Homebrew (github.com/hertebeznat-cell/alice-homebrew,
//! MIT): what the speaker plays, summed up as loudness, peak and 12 frequency bands, goes to its
//! manager on 127.0.0.1:18789 as `ALICEAU1` and 14 little-endian f32 in [0, 1], and its music
//! ring draws them. The numbers are worked out as in its AirPlay plugin's `audio_meter.h` (MIT,
//! Alice Homebrew contributors), so the ring looks the same for both players.
//!
//! Only these summaries leave the process, and only to this machine; with nobody listening a
//! datagram is simply dropped. The card plays what is written up to half a second later, so a
//! summary waits until its frames are heard.
use crate::ducking::CHANNELS;
use std::{
    collections::VecDeque,
    f64::consts::PI,
    net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket},
};

const MANAGER: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18789);
/// Frames in one summary.
const BLOCK: usize = 1024;
/// The bands' centres, Hz.
const BANDS: [f64; 12] = [
    80.0, 120.0, 180.0, 280.0, 430.0, 650.0, 1000.0, 1500.0, 2300.0, 3500.0, 5500.0, 8500.0,
];
/// Summaries not heard yet: more than a second of them is never due.
const WAITING: usize = 64;
const PACKET: usize = 64;

pub struct Meter {
    socket: Option<UdpSocket>,
    window: Vec<f64>,
    coeff: [f64; 12],
    rate: u32,
    block: Vec<f64>,
    blocks: u64,
    /// The output frame each summary's block ends at, and the summary.
    waiting: VecDeque<(u64, [u8; PACKET])>,
}

impl Meter {
    pub fn new() -> Self {
        let socket = UdpSocket::bind("127.0.0.1:0")
            .and_then(|socket| socket.set_nonblocking(true).map(|()| socket))
            .ok();
        Self {
            socket,
            window: (0..BLOCK)
                .map(|i| 0.5 - 0.5 * (2.0 * PI * i as f64 / (BLOCK - 1) as f64).cos())
                .collect(),
            coeff: [0.0; 12],
            rate: 0,
            block: Vec::with_capacity(BLOCK),
            blocks: 0,
            waiting: VecDeque::new(),
        }
    }

    /// Interleaved stereo `samples` at `rate`, the last of them output frame `end`.
    pub fn feed(&mut self, samples: &[i16], rate: u32, end: u64) {
        if self.socket.is_none() || rate < 16_000 {
            return;
        }
        if rate != self.rate {
            self.rate = rate;
            self.block.clear();
            for (coeff, band) in self.coeff.iter_mut().zip(BANDS) {
                *coeff = 2.0 * (2.0 * PI * band / f64::from(rate)).cos();
            }
        }
        let frames = samples.as_chunks::<CHANNELS>().0;
        let start = end.saturating_sub(frames.len() as u64);
        for (i, frame) in frames.iter().enumerate() {
            let sum: f64 = frame.iter().map(|&s| f64::from(s)).sum();
            self.block.push(sum / (32768.0 * CHANNELS as f64));
            if self.block.len() < BLOCK {
                continue;
            }
            // Every other block: about 21 summaries a second at 44.1 kHz, as AirPlay sends.
            self.blocks += 1;
            if self.blocks.is_multiple_of(2) {
                if self.waiting.len() == WAITING {
                    self.waiting.pop_front();
                }
                let values = summary(&self.block, &self.window, &self.coeff);
                self.waiting
                    .push_back((start + i as u64 + 1, packet(&values)));
            }
            self.block.clear();
        }
    }

    /// The card has played `played` frames: the newest summary of those goes out.
    pub fn heard(&mut self, played: u64) {
        if let (Some(packet), Some(socket)) = (self.due(played), &self.socket) {
            let _ = socket.send_to(&packet, MANAGER);
        }
    }

    /// The newest summary heard by now; older ones due at the same time are stale.
    fn due(&mut self, played: u64) -> Option<[u8; PACKET]> {
        let mut newest = None;
        while self.waiting.front().is_some_and(|(end, _)| *end <= played) {
            newest = self.waiting.pop_front().map(|(_, packet)| packet);
        }
        newest
    }
}

/// Loudness (RMS), peak, then the bands, each in [0, 1].
fn summary(block: &[f64], window: &[f64], coeff: &[f64; 12]) -> [f32; 14] {
    let n = block.len() as f64;
    let squares: f64 = block.iter().map(|x| x * x).sum();
    let peak = block.iter().fold(0.0_f64, |peak, x| peak.max(x.abs()));
    let mut values = [0.0_f32; 14];
    values[0] = (squares / n).sqrt().min(1.0) as f32;
    values[1] = peak.min(1.0) as f32;
    for (value, &c) in values[2..].iter_mut().zip(coeff) {
        // Goertzel: the energy at one frequency.
        let (mut a, mut b) = (0.0_f64, 0.0_f64);
        for (x, w) in block.iter().zip(window) {
            let next = x * w + c * a - b;
            b = a;
            a = next;
        }
        let energy = (a * a + b * b - c * a * b).max(0.0);
        *value = (4.0 * energy.sqrt() / n).min(1.0) as f32;
    }
    values
}

fn packet(values: &[f32; 14]) -> [u8; PACKET] {
    let mut packet = [0; PACKET];
    packet[..8].copy_from_slice(b"ALICEAU1");
    for (bytes, value) in packet[8..].as_chunks_mut::<4>().0.iter_mut().zip(values) {
        *bytes = value.to_le_bytes();
    }
    packet
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tone(hz: f64, amplitude: f64, rate: u32, frames: usize) -> Vec<i16> {
        (0..frames)
            .flat_map(|i| {
                let s = (amplitude * 32767.0 * (2.0 * PI * hz * i as f64 / f64::from(rate)).sin())
                    as i16;
                [s, s]
            })
            .collect()
    }
    fn values(packet: &[u8; PACKET]) -> Vec<f32> {
        packet[8..]
            .as_chunks::<4>()
            .0
            .iter()
            .map(|b| f32::from_le_bytes(*b))
            .collect()
    }

    #[test]
    fn the_packet_is_the_managers_format() {
        let mut v = [0.0_f32; 14];
        v[0] = 0.5;
        v[13] = 1.0;
        let p = packet(&v);
        assert_eq!(&p[..8], b"ALICEAU1");
        assert_eq!(p[8..12], 0.5_f32.to_le_bytes());
        assert_eq!(p[60..64], 1.0_f32.to_le_bytes());
        assert_eq!(values(&p), v);
    }

    #[test]
    fn a_tone_lights_its_own_band() {
        let mut meter = Meter::new();
        meter.feed(
            &tone(1000.0, 0.5, 44_100, 2 * BLOCK),
            44_100,
            2 * BLOCK as u64,
        );
        let p = meter.due(u64::MAX).expect("a summary of the second block");
        let v = values(&p);
        assert!((v[0] - 0.354).abs() < 0.01, "rms {}", v[0]);
        assert!((v[1] - 0.5).abs() < 0.01, "peak {}", v[1]);
        let loudest = (2..14).max_by(|&a, &b| v[a].total_cmp(&v[b])).unwrap();
        assert_eq!(BANDS[loudest - 2], 1000.0);
        assert!(v.iter().all(|x| (0.0..=1.0).contains(x)));
    }

    #[test]
    fn silence_and_a_full_square_wave_stay_in_range() {
        let mut meter = Meter::new();
        meter.feed(&vec![0; 4 * BLOCK], 48_000, 2 * BLOCK as u64);
        assert!(
            values(&meter.due(u64::MAX).unwrap())
                .iter()
                .all(|x| *x == 0.0)
        );
        let square: Vec<i16> = (0..4 * BLOCK)
            .map(|i| if i / 40 % 2 == 0 { i16::MAX } else { i16::MIN })
            .collect();
        meter.feed(&square, 48_000, 4 * BLOCK as u64);
        let v = values(&meter.due(u64::MAX).unwrap());
        assert!(v.iter().all(|x| (0.0..=1.0).contains(x)), "{v:?}");
        assert!(v[1] > 0.99);
    }

    #[test]
    fn a_summary_waits_for_its_frames_to_be_heard() {
        let mut meter = Meter::new();
        // Four blocks written at once, ending at frame 5000: summaries of blocks 2 and 4.
        meter.feed(&vec![1000; 8 * BLOCK], 44_100, 5000);
        let start = 5000 - 4 * BLOCK as u64;
        assert!(meter.due(start + 2 * BLOCK as u64 - 1).is_none());
        assert!(meter.due(start + 2 * BLOCK as u64).is_some());
        assert!(meter.due(start + 4 * BLOCK as u64 - 1).is_none());
        assert!(meter.due(start + 4 * BLOCK as u64).is_some());
        assert!(meter.due(u64::MAX).is_none());
    }

    #[test]
    fn after_a_gap_only_the_newest_goes_out() {
        let mut meter = Meter::new();
        meter.feed(&vec![1000; 2 * 8 * BLOCK], 44_100, 8 * BLOCK as u64);
        assert_eq!(meter.waiting.len(), 4);
        assert!(meter.due(8 * BLOCK as u64).is_some());
        assert!(meter.waiting.is_empty());
    }

    #[test]
    fn a_new_rate_starts_a_new_block() {
        let mut meter = Meter::new();
        meter.feed(&vec![1000; 2 * (BLOCK + BLOCK / 2)], 44_100, 1536);
        meter.feed(&vec![1000; 2 * (BLOCK / 2)], 48_000, 2048);
        assert!(
            meter.waiting.is_empty(),
            "half a block at 48 kHz is not a block"
        );
    }
}
