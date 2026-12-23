use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering::Relaxed;

const BINS: usize = 2208;
const MULTIPLIER: f64 = 34.998833302220895;
const ACCURACY: f64 = 0.009999999999999957;
const SMALLEST: f64 = 2.2700248455477507E-308;
const SIGNIFICAND: u64 = 0x000f_ffff_ffff_ffff;
const EXPONENT: u64 = 0x7ff0_0000_0000_0000;
const ONE: u64 = 0x3ff0_0000_0000_0000;

pub struct Sketch {
    zero: AtomicU64,
    positive: Box<[AtomicU64]>,
    negative: Box<[AtomicU64]>,
}

const fn high(value: f64) -> i32 {
    (value.to_bits() >> 32) as i32
}

fn with_high(value: f64, high: i32) -> f64 {
    f64::from_bits(u64::from(high as u32) << 32 | value.to_bits() & 0xffff_ffff)
}

fn cbrt(x: f64) -> f64 {
    if x == 0.0 || !x.is_finite() {
        return x;
    }
    let sign = if x < 0.0 { -1.0 } else { 1.0 };
    let x = x.abs();
    let t = if x < f64::MIN_POSITIVE {
        let t = 18_014_398_509_481_984.0 * x;
        with_high(t, high(t) / 3 + 696_219_795)
    } else {
        with_high(0.0, high(x) / 3 + 715_094_163)
    };
    let r = t * t / x;
    let s = 0.542_857_142_857_142_8 + r * t;
    let t = t
        * (0.357_142_857_142_857_15
            + 1.607_142_857_142_857_2
                / (s + 1.414_285_714_285_714_4 + -0.705_306_122_448_979_6 / s));
    let t = f64::from_bits(t.to_bits() & !0xffff_ffff);
    let t = with_high(t, high(t) + 1);
    let s = t * t;
    let r = x / s;
    let w = t + t;
    let r = (r - t) / (w + r);
    sign * (t + t * r)
}

fn index(value: f64) -> usize {
    let bits = value.to_bits();
    let significand = f64::from_bits(bits & SIGNIFICAND | ONE) - 1.0;
    let exponent = (((bits & EXPONENT) >> 52) as i64 - 1023) as f64;
    let log = ((0.171_428_571_428_571_43 * significand + -0.6) * significand
        + 1.428_571_428_571_428_6)
        * significand
        + exponent;
    let index = log * MULTIPLIER;
    let index = if index >= 0.0 { index as i32 } else { index as i32 - 1 };
    usize::try_from(index).unwrap_or(0).min(BINS - 1)
}

fn value(index: usize) -> f64 {
    let x = index as f64 / MULTIPLIER;
    let exponent = x.floor() as i64;
    let e = 0.890_448_979_591_836_9 - 0.793_469_387_755_102_1 * (x - exponent as f64);
    let u = cbrt((e - (e * e - -0.210_421_339_951_890_7).sqrt()) / 2.0);
    let plus_one = -(-0.6 + u + -0.374_693_877_551_020_35 / u) / 0.514_285_714_285_714_2 + 1.0;
    let bits = ((exponent + 1023) << 52) as u64 & EXPONENT | plus_one.to_bits() & SIGNIFICAND;
    f64::from_bits(bits) * (1.0 + ACCURACY)
}

impl Sketch {
    pub fn new() -> Self {
        let bins = || (0..BINS).map(|_| AtomicU64::new(0)).collect();
        Self { zero: AtomicU64::new(0), positive: bins(), negative: bins() }
    }

    pub fn reset(&self) {
        self.zero.store(0, Relaxed);
        self.positive.iter().chain(&self.negative).for_each(|bin| bin.store(0, Relaxed));
    }

    pub fn accept(&self, value: i64) {
        let value = value as f64;
        let bin = if value > SMALLEST {
            &self.positive[index(value)]
        } else if value < -SMALLEST {
            &self.negative[index(-value)]
        } else {
            &self.zero
        };
        bin.store(bin.load(Relaxed) + 1, Relaxed);
    }

    pub fn quantile(&self, quantile: f64) -> Option<f64> {
        let counts =
            |bins: &[AtomicU64]| bins.iter().map(|bin| bin.load(Relaxed) as f64).sum::<f64>();
        let zero = self.zero.load(Relaxed) as f64;
        let count = zero + counts(&self.negative) + counts(&self.positive);
        if count == 0.0 {
            return None;
        }
        let rank = quantile * (count - 1.0);
        let mut seen = 0.0;
        let mut reaches = |bin: &AtomicU64| {
            seen += bin.load(Relaxed) as f64;
            seen > rank
        };
        if let Some(at) = self.negative.iter().rposition(&mut reaches) {
            return Some(-value(at));
        }
        if reaches(&self.zero) {
            return Some(0.0);
        }
        self.positive.iter().position(reaches).map(value)
    }
}

#[cfg(test)]
mod tests {
    use rivule_core::JavaReal;

    use super::{Sketch, cbrt, index, value};

    #[test]
    fn values_follow_sketches_java() {
        let java = [
            (1.0, 0, "1.01"),
            (2.0, 34, "1.9813812853544068"),
            (3.0, 55, "3.0001207865259647"),
            (36.0, 180, "35.69989444930044"),
            (174.0, 260, "173.92215622950218"),
            (227.0, 273, "225.29497404468538"),
            (290.0, 286, "291.31633889243733"),
            (12345.0, 475, "12291.916561359772"),
            (1e9, 1046, "1.0035925540430379E9"),
            (9.2e18, 2204, "9.150346120332413E18"),
        ];
        for (input, at, text) in java {
            assert_eq!(index(input), at, "{input}");
            assert_eq!(JavaReal(value(at)).to_string(), text, "{input}");
        }
        assert_eq!(cbrt(-27.0), -3.0);
    }

    #[test]
    fn quantiles_follow_sketches_java() {
        let sketch = Sketch::new();
        let java = [
            (174, ["173.92215622950218"; 3]),
            (290, ["173.92215622950218"; 3]),
            (280, ["280.02439137079807"; 3]),
            (0, ["173.92215622950218", "280.02439137079807", "280.02439137079807"]),
            (-3, ["173.92215622950218", "280.02439137079807", "280.02439137079807"]),
            (36, ["35.69989444930044", "280.02439137079807", "280.02439137079807"]),
            (227, ["173.92215622950218", "280.02439137079807", "280.02439137079807"]),
            (1, ["35.69989444930044", "280.02439137079807", "280.02439137079807"]),
            (5000, ["173.92215622950218", "291.31633889243733", "291.31633889243733"]),
        ];
        assert_eq!(sketch.quantile(0.5), None);
        for (lag, expected) in java {
            sketch.accept(lag);
            let found =
                [0.5, 0.95, 0.99].map(|at| sketch.quantile(at).map(|q| JavaReal(q).to_string()));
            assert_eq!(found, expected.map(|text| Some(text.into())), "{lag}");
        }
        sketch.reset();
        assert_eq!(sketch.quantile(0.99), None);
    }
}
