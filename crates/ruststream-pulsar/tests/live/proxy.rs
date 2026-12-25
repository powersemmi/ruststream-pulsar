//! A wire proxy in front of the stand, for the failures a healthy standalone broker does not
//! produce on demand.
//!
//! The broker takes every well-formed seek and subscribe, so the proxy edits the command on its
//! way there: a seek under a consumer id the broker knows nothing of is refused with the cursor
//! where it was, and a subscribe to a name that is no topic is refused for good. Towards
//! the client it breaks a delivery the client then fails to read.

use std::collections::HashSet;
use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

/// `BaseCommand { type: SEEK, seek: .. }`, as the client encodes its first bytes.
const SEEK: [u8; 4] = [0x08, 0x1c, 0xe2, 0x01];

/// The first byte of the seek's consumer id: after the command's tag and length, and the id's tag.
const CONSUMER_ID: usize = 6;

/// `BaseCommand { type: SUBSCRIBE, subscribe: .. }`.
const SUBSCRIBE: [u8; 3] = [0x08, 0x04, 0x22];

/// The property that marks a delivery for the proxy to break.
pub(crate) const UNREADABLE: (&str, &str) = ("break", "x");

/// The magic number ahead of the checksum of a frame that carries a payload.
const MAGIC: [u8; 2] = [0x0e, 0x01];

#[derive(Default)]
struct Faults {
    seek: AtomicBool,
    /// How long the next seek is held on its way to the broker, in milliseconds.
    stall: AtomicU64,
    /// Subscribes of consumers the proxy has not seen.
    new_consumers: AtomicBool,
    every_subscribe: AtomicBool,
    seen: Mutex<HashSet<u64>>,
    clients: Mutex<Vec<TcpStream>>,
}

pub(crate) struct FaultProxy {
    url: String,
    faults: Arc<Faults>,
}

impl FaultProxy {
    /// Listens beside the stand at `url`. A lookup answers with the stand's own address, which
    /// the proxy rewrites to its own, so the port has to be written in as many bytes.
    pub(crate) fn start(url: &str) -> Self {
        let stand = url
            .strip_prefix("pulsar://")
            .expect("a pulsar url")
            .to_owned();
        let listener = (6660..6760)
            .find_map(|port| TcpListener::bind(("127.0.0.1", port)).ok())
            .expect("a free four-digit port");
        let own = listener.local_addr().expect("bound").to_string();
        assert_eq!(own.len(), stand.len(), "the addresses differ in length");
        let faults = Arc::new(Faults::default());
        let proxy = Self {
            url: format!("pulsar://{own}"),
            faults: Arc::clone(&faults),
        };
        thread::spawn(move || {
            for client in listener.incoming().flatten() {
                let server = TcpStream::connect(&stand).expect("the stand answers");
                let (up, down) = (
                    client.try_clone().expect("clones"),
                    server.try_clone().expect("clones"),
                );
                faults
                    .clients
                    .lock()
                    .expect("not poisoned")
                    .push(client.try_clone().expect("clones"));
                let requests = Arc::clone(&faults);
                thread::spawn(move || {
                    forward(up, down, |frame| requests.request(frame));
                });
                let (stand, own) = (stand.clone(), own.clone());
                thread::spawn(move || {
                    forward(server, client, |frame| {
                        replace(frame, stand.as_bytes(), own.as_bytes());
                        break_marked(frame);
                    });
                });
            }
        });
        proxy
    }

    /// The address a client connects to instead of the stand's.
    pub(crate) fn url(&self) -> &str {
        &self.url
    }

    /// The next seek that goes through is refused.
    pub(crate) fn refuse_the_next_seek(&self) {
        self.faults.seek.store(true, Ordering::SeqCst);
    }

    /// The next seek reaches the broker this much later.
    pub(crate) fn stall_the_next_seek(&self, delay: Duration) {
        let millis = u64::try_from(delay.as_millis()).expect("a short delay");
        self.faults.stall.store(millis, Ordering::SeqCst);
    }

    /// Every consumer opened from now on is refused; the ones that exist may subscribe again.
    pub(crate) fn refuse_new_consumers(&self) {
        self.faults.new_consumers.store(true, Ordering::SeqCst);
    }

    /// Cuts every connection, and refuses every subscribe after it: the client gives up.
    pub(crate) fn lose_the_consumers(&self) {
        self.faults.every_subscribe.store(true, Ordering::SeqCst);
        for client in self.faults.clients.lock().expect("not poisoned").drain(..) {
            let _ = client.shutdown(Shutdown::Both);
        }
    }
}

impl Faults {
    /// Edits one command of the client.
    fn request(&self, frame: &mut [u8]) {
        let command = &frame[4..];
        if command.starts_with(&SEEK) {
            thread::sleep(Duration::from_millis(self.stall.swap(0, Ordering::SeqCst)));
            if self.seek.swap(false, Ordering::SeqCst) {
                // Keeps the varint's continuation bit, so the length stays.
                frame[4 + CONSUMER_ID] ^= 0x40;
            }
        } else if command.starts_with(&SUBSCRIBE) {
            let consumer = consumer_of(&command[SUBSCRIBE.len()..]);
            let new = self.seen.lock().expect("not poisoned").insert(consumer);
            if self.every_subscribe.load(Ordering::SeqCst)
                || new && self.new_consumers.load(Ordering::SeqCst)
            {
                refuse_topic(frame);
            }
        }
    }
}

/// Turns the topic of a subscribe into a name of two parts, which the broker refuses: the topic
/// is the command's first string, and every test topic starts with `it-`.
fn refuse_topic(frame: &mut [u8]) {
    if let Some(at) = frame.windows(3).position(|window| window == b"it-") {
        frame[at..at + 3].copy_from_slice(b"a/b");
    }
}

/// Reads a protobuf varint off the front of `bytes`.
fn varint(bytes: &mut &[u8]) -> u64 {
    let mut value = 0;
    for shift in (0..64).step_by(7) {
        let (&byte, rest) = bytes.split_first().expect("a whole varint");
        *bytes = rest;
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            break;
        }
    }
    value
}

/// The `consumer_id` (field 4) of a `CommandSubscribe`, `body` starting at its length.
fn consumer_of(mut body: &[u8]) -> u64 {
    varint(&mut body);
    while !body.is_empty() {
        let tag = varint(&mut body);
        let value = varint(&mut body);
        if tag >> 3 == 4 {
            return value;
        }
        if tag & 7 == 2 {
            body = &body[usize::try_from(value).expect("a length")..];
        }
    }
    panic!("a subscribe without a consumer id");
}

/// Turns the property [`UNREADABLE`] of a delivery into a compression type no client knows, and
/// rewrites the checksum over the change.
fn break_marked(frame: &mut [u8]) {
    // `properties { key: "break", value: "x" }`, and as many bytes of `compression: 99`.
    const MARK: &[u8] = b"\x22\x0a\x0a\x05break\x12\x01x";
    let Some(at) = frame.windows(MARK.len()).position(|window| window == MARK) else {
        return;
    };
    let command = 4 + usize::try_from(u32::from_be_bytes(
        frame[..4].try_into().expect("four bytes"),
    ))
    .expect("a length");
    if frame.get(command..command + 2) != Some(&MAGIC) {
        return;
    }
    for pair in frame[at..at + MARK.len()].as_chunks_mut::<2>().0 {
        pair.copy_from_slice(&[0x40, 99]);
    }
    let checked = command + 6;
    let checksum = crc32c(&frame[checked..]);
    frame[command + 2..checked].copy_from_slice(&checksum.to_be_bytes());
}

fn crc32c(bytes: &[u8]) -> u32 {
    !bytes.iter().fold(!0, |crc, &byte| {
        (0..8).fold(crc ^ u32::from(byte), |crc, _| {
            (crc >> 1) ^ (0x82f6_3b78 & 0u32.wrapping_sub(crc & 1))
        })
    })
}

/// Relays length-prefixed frames until either side closes.
fn forward(mut from: TcpStream, mut to: TcpStream, mut edit: impl FnMut(&mut [u8])) {
    let relay = |from: &mut TcpStream, to: &mut TcpStream, edit: &mut dyn FnMut(&mut [u8])| {
        let mut length = [0; 4];
        from.read_exact(&mut length)?;
        let mut frame = vec![0; u32::from_be_bytes(length) as usize];
        from.read_exact(&mut frame)?;
        edit(&mut frame);
        to.write_all(&length)?;
        to.write_all(&frame)?;
        Ok::<_, io::Error>(())
    };
    while relay(&mut from, &mut to, &mut edit).is_ok() {}
    let _ = to.shutdown(Shutdown::Both);
}

fn replace(frame: &mut [u8], from: &[u8], to: &[u8]) {
    let mut at = 0;
    while at + from.len() <= frame.len() {
        if &frame[at..at + from.len()] == from {
            frame[at..at + from.len()].copy_from_slice(to);
        }
        at += 1;
    }
}
