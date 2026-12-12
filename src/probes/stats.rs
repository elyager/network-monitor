/// Statistical helpers for latency, jitter, and throughput consistency.

pub fn percentile(values: &[f64], p: f64) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(|a, b| a.total_cmp(b));
    let n = sorted.len();
    if n == 1 {
        return Some(sorted[0]);
    }
    let rank = (p / 100.0) * ((n - 1) as f64);
    let low = rank.floor() as usize;
    let high = rank.ceil() as usize;
    if low == high {
        Some(sorted[low])
    } else {
        let weight = rank - (low as f64);
        Some(sorted[low] * (1.0 - weight) + sorted[high] * weight)
    }
}

pub fn min_val(values: &[f64]) -> Option<f64> {
    values.iter().copied().reduce(f64::min)
}

pub fn max_val(values: &[f64]) -> Option<f64> {
    values.iter().copied().reduce(f64::max)
}

pub fn mean(values: &[f64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    Some(values.iter().sum::<f64>() / values.len() as f64)
}

/// Mean absolute difference between consecutive samples (standard network jitter).
pub fn jitter(samples: &[f64]) -> Option<f64> {
    if samples.len() < 2 {
        return None;
    }
    let sum: f64 = samples.windows(2).map(|w| (w[1] - w[0]).abs()).sum();
    Some(sum / (samples.len() - 1) as f64)
}

/// Coefficient of variation (%) = (stddev / mean) * 100.
pub fn cv_pct(samples: &[f64]) -> Option<f64> {
    if samples.len() < 2 {
        return None;
    }
    let m = mean(samples)?;
    if m <= 0.0 {
        return None;
    }
    let var = samples.iter().map(|v| (v - m).powi(2)).sum::<f64>() / samples.len() as f64;
    Some((var.sqrt() / m) * 100.0)
}

pub fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_percentile_and_jitter() {
        let vals = vec![10.0, 20.0, 30.0, 40.0, 50.0];
        assert_eq!(percentile(&vals, 50.0), Some(30.0));
        assert_eq!(percentile(&vals, 0.0), Some(10.0));
        assert_eq!(percentile(&vals, 100.0), Some(50.0));
        assert_eq!(jitter(&vals), Some(10.0));
    }
}
