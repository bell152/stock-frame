use crate::indicators::Indicator;
use polars::prelude::*;
use std::error::Error;

pub struct Macd {
    fast_period: usize,
    slow_period: usize,
    signal_period: usize,
}

impl Macd {
    pub fn new() -> Self {
        // 从环境变量读取参数，使用默认值作为后备
        let fast = std::env::var("MACD_FAST_PERIOD")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(12);
        let slow = std::env::var("MACD_SLOW_PERIOD")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(26);
        let signal = std::env::var("MACD_SIGNAL_PERIOD")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(9);
        
        Self {
            fast_period: fast,
            slow_period: slow,
            signal_period: signal,
        }
    }
}

impl Indicator for Macd {
    fn name(&self) -> &str {
        "macd"
    }
    
    fn calculate(&self, df: &DataFrame) -> Result<DataFrame, Box<dyn Error + Send + Sync>> {
        // MACD 计算逻辑:
        // 1. 计算 fast_period 期 EMA（快线）
        // 2. 计算 slow_period 期 EMA（慢线）
        // 3. DIF = 快线 - 慢线
        // 4. DEA = DIF 的 signal_period 期 EMA（信号线）
        // 5. MACD = (DIF - DEA) * 2
        
        let lazy_df = df.clone().lazy();
        
        // 计算 alpha: 2 / (period + 1)
        let fast_alpha = 2.0 / (self.fast_period as f64 + 1.0);
        let slow_alpha = 2.0 / (self.slow_period as f64 + 1.0);
        let signal_alpha = 2.0 / (self.signal_period as f64 + 1.0);
        
        let result = lazy_df
            // 使用指数加权移动平均 (EWMA) 计算 EMA
            .with_columns([
                col("adj_close")
                    .ewm_mean(EWMOptions {
                        alpha: fast_alpha,
                        adjust: true,
                        bias: false,
                        min_periods: self.fast_period,
                        ignore_nulls: false,
                    })
                    .alias("ema_fast"),
                col("adj_close")
                    .ewm_mean(EWMOptions {
                        alpha: slow_alpha,
                        adjust: true,
                        bias: false,
                        min_periods: self.slow_period,
                        ignore_nulls: false,
                    })
                    .alias("ema_slow"),
            ])
            // 计算 DIF (快线 - 慢线)
            .with_columns([
                (col("ema_fast") - col("ema_slow")).alias("dif"),
            ])
            // 计算 DEA (DIF 的 EMA)
            .with_columns([
                col("dif")
                    .ewm_mean(EWMOptions {
                        alpha: signal_alpha,
                        adjust: true,
                        bias: false,
                        min_periods: self.signal_period,
                        ignore_nulls: false,
                    })
                    .alias("dea"),
            ])
            // 计算 MACD = (DIF - DEA) * 2
            .with_columns([
                ((col("dif") - col("dea")) * lit(2.0)).alias("macd"),
            ])
            .collect()?;
        
        Ok(result)
    }
}