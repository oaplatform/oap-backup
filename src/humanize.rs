//! Formats values for people, in logs and in CLI output.

/// A size in binary units with one decimal: "512 B", "1.2 MiB", "118.4 GiB".
pub fn bytes(n: i64) -> String {
    const UNIT: f64 = 1024.0;
    if n < 1024 {
        return format!("{n} B");
    }
    let (mut value, mut suffix) = (n as f64, "");
    for s in ["KiB", "MiB", "GiB", "TiB"] {
        value /= UNIT;
        suffix = s;
        if value < UNIT {
            break;
        }
    }
    format!("{value:.1} {suffix}")
}

#[cfg(test)]
mod tests {
    use super::bytes;

    #[test]
    fn sizes() {
        for (n, want) in [
            (0, "0 B"),
            (1023, "1023 B"),
            (1024, "1.0 KiB"),
            (1536, "1.5 KiB"),
            (1_233_408, "1.2 MiB"),
            (3 << 20, "3.0 MiB"),
            (5 << 30, "5.0 GiB"),
            (2 << 40, "2.0 TiB"),
            (3000 * (1 << 40), "3000.0 TiB"),
        ] {
            assert_eq!(bytes(n), want);
        }
    }
}
