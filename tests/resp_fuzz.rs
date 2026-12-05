//! Randomized fuzzing of the RESP request parser — the one component that
//! reads bytes an attacker fully controls. No server, no sockets: the parser
//! is a pure function, so hundreds of thousands of adversarial inputs run in
//! well under a second of CI time.
//!
//! Properties checked on every input:
//! - never panics (the point of the exercise),
//! - `Ok(Some((_, consumed)))` always has `0 < consumed <= input.len()`,
//! - a valid encoded frame parses back to exactly its arguments,
//! - every strict prefix of a valid multibulk frame is `Ok(None)` — an
//!   incremental parser must neither error on nor misparse a partial read.
//!
//! Failures print the seed; reproduce with VELOX_FUZZ_SEED=<seed>.

use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use velox::resp::parse_command;

fn seed() -> u64 {
    std::env::var("VELOX_FUZZ_SEED")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(rand::random)
}

/// The parse result must be structurally sane, whatever the input was.
fn check(input: &[u8], seed: u64) {
    if let Ok(Some((_, consumed))) = parse_command(input) {
        assert!(
            consumed > 0 && consumed <= input.len(),
            "bogus consumed={consumed} for {} input bytes (seed {seed})",
            input.len()
        );
    }
}

/// Encode args as a RESP2 multibulk frame.
fn encode(args: &[Vec<u8>]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for a in args {
        out.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
        out.extend_from_slice(a);
        out.extend_from_slice(b"\r\n");
    }
    out
}

fn random_args(rng: &mut StdRng) -> Vec<Vec<u8>> {
    let argc = rng.gen_range(1..6);
    (0..argc)
        .map(|_| {
            let len = rng.gen_range(0..40);
            (0..len).map(|_| rng.gen::<u8>()).collect()
        })
        .collect()
}

#[test]
fn random_garbage_never_panics() {
    let seed = seed();
    let mut rng = StdRng::seed_from_u64(seed);
    for _ in 0..100_000 {
        let len = rng.gen_range(0..200);
        let mut buf: Vec<u8> = (0..len).map(|_| rng.gen()).collect();
        // Half the time, start with a protocol byte so the deeper multibulk
        // and inline paths are actually exercised.
        if !buf.is_empty() && rng.gen_bool(0.5) {
            buf[0] = b"*$+-:"[rng.gen_range(0..5)];
        }
        check(&buf, seed);
    }
}

#[test]
fn valid_frames_round_trip_and_survive_mutation() {
    let seed = seed();
    let mut rng = StdRng::seed_from_u64(seed);
    for _ in 0..50_000 {
        let args = random_args(&mut rng);
        let frame = encode(&args);

        // Exact round trip.
        match parse_command(&frame) {
            Ok(Some((parsed, consumed))) => {
                assert_eq!(parsed, args, "round trip mangled args (seed {seed})");
                assert_eq!(consumed, frame.len(), "wrong consumed (seed {seed})");
            }
            other => panic!("valid frame failed to parse: {other:?} (seed {seed})"),
        }

        // Flip 1-3 bytes anywhere: must not panic, must stay structurally sane.
        let mut mutated = frame.clone();
        for _ in 0..rng.gen_range(1..4) {
            let i = rng.gen_range(0..mutated.len());
            mutated[i] = rng.gen();
        }
        check(&mutated, seed);

        // Random truncation + random trailing garbage.
        let cut = rng.gen_range(0..frame.len());
        let mut sliced = frame[..cut].to_vec();
        check(&sliced, seed);
        for _ in 0..rng.gen_range(0..20) {
            sliced.push(rng.gen());
        }
        check(&sliced, seed);
    }
}

#[test]
fn every_prefix_of_a_valid_frame_asks_for_more() {
    let seed = seed();
    let mut rng = StdRng::seed_from_u64(seed);
    for _ in 0..2_000 {
        let args = random_args(&mut rng);
        let frame = encode(&args);
        for cut in 0..frame.len() {
            match parse_command(&frame[..cut]) {
                Ok(None) => {}
                other => panic!(
                    "prefix {cut}/{} of a valid frame must be Ok(None), got {other:?} \
                     (seed {seed})",
                    frame.len()
                ),
            }
        }
    }
}

#[test]
fn adversarial_headers_are_rejected_not_allocated() {
    // Headers that CLAIM enormous sizes must be refused as protocol errors
    // (or held as incomplete), never answered by attempting the allocation.
    for case in [
        &b"*2147483647\r\n"[..],
        b"*-1\r\n",
        b"*+2\r\n$3\r\nGET\r\n$1\r\nk\r\n",
        b"*2\r\n$0005\r\nhello\r\n$1\r\nk\r\n",
        b"*2\r\n$536870913\r\n", // one over MAX_BULK
        b"*65537\r\n",           // one over MAX_ARGC
        b"$5\r\nhello\r\n",      // bulk without multibulk header -> inline path
    ] {
        check(case, 0);
    }
    assert!(parse_command(b"*2147483647\r\n").is_err());
    assert!(parse_command(b"*2\r\n$536870913\r\n").is_err());
    assert!(parse_command(b"*+2\r\n").is_err());
    assert!(parse_command(b"*2\r\n$0005\r\nhello\r\n").is_err());
}
