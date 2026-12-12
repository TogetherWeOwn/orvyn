#[path = "../../../../crates/par2/src/gf.rs"]
mod gf;

const INITIAL: u16 = 0xa55a;

fn product(factor: u16, word: u16) -> u16 {
    let mut polynomial = 0u32;
    for bit in 0..16 {
        if word & (1 << bit) != 0 {
            polynomial ^= u32::from(factor) << bit;
        }
    }
    for bit in (16..=30).rev() {
        if polynomial & (1 << bit) != 0 {
            polynomial ^= 0x1100b << (bit - 16);
        }
    }
    polynomial as u16
}

#[no_mangle]
pub fn check() -> u64 {
    let input = (0..=u16::MAX)
        .flat_map(u16::to_le_bytes)
        .collect::<Vec<_>>();
    let mut scratch = gf::Planes::zeroed(input.len());
    let words = scratch.load(&input);
    let initial = INITIAL.to_le_bytes().repeat(input.len() / 2);
    let mut sum = gf::Planes::zeroed(input.len());
    let mut output = vec![0; input.len()];
    let mut checked = 0u64;

    for factor in 0..=u16::MAX {
        sum.load(&initial);
        sum.mul_add(words, factor);
        sum.join(&mut output);

        let low: [_; 256] = std::array::from_fn(|b| product(factor, b as u16));
        let high: [_; 256] = std::array::from_fn(|b| product(factor, (b as u16) << 8));
        for (word, pair) in output.as_chunks::<2>().0.iter().enumerate() {
            let expected = INITIAL ^ low[word & 255] ^ high[word >> 8];
            let actual = u16::from_le_bytes(*pair);
            if actual != expected {
                return [factor, word as u16, expected, actual]
                    .into_iter()
                    .fold(0, |bits, value| (bits << 16) | u64::from(value));
            }
            checked += 1;
        }
    }
    assert_eq!(checked, 1 << 32);
    0
}
