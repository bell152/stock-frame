use crate::indicators::Indicator;
use polars::prelude::*;
use std::error::Error;

pub struct Bollinger {
    period: usize,
    std_dev_multiplier: f64,
}

impl Bollinger {
    pub fn new() -> Self {
        // 从环境变量读取参数，使用默认值作为后备
        let period = std::env::var("BOLLINGER_PERIOD")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(20);
        let std_dev = std::env::var("BOLLINGER_STD_DEV")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(2.0);
        
        Self {
            period,
            std_dev_multiplier: std_dev,
        }
    }
}

impl Indicator for Bollinger {
    fn name(&self) -> &str {
        "bollinger"
    }
    
    fn calculate(&self, df: &DataFrame) -> Result<DataFrame, Box<dyn Error + Send + Sync>> {
        // 布林带计算逻辑:
        // Middle Band = N-period SMA
        // Upper Band = SMA + K * StdDev
        // Lower Band = SMA - K * StdDev
        
        let lazy_df = df.clone().lazy();
        
        let result = lazy_df
            .with_columns([
                // 中轨线：N 周期简单移动平均
                col("adj_close").rolling_mean(RollingOptionsFixedWindow {
                    window_size: self.period,
                    min_periods: self.period,
                    weights: None,
                    center: false,
                    fn_params: None,
                }).alias("middle_band"),
                // 标准差
                col("adj_close").rolling_std(RollingOptionsFixedWindow {
                    window_size: self.period,
                    min_periods: self.period,
                    weights: None,
                    center: false,
                    fn_params: None,
                }).alias("std_dev"),
            ])
            .with_columns([
                // 上轨线：中轨线 + K * 标准差
                (col("middle_band") + lit(self.std_dev_multiplier) * col("std_dev")).alias("upper_band"),
                // 下轨线：中轨线 - K * 标准差
                (col("middle_band") - lit(self.std_dev_multiplier) * col("std_dev")).alias("lower_band"),
            ])
            .collect()?;
        
        Ok(result)
    }
}