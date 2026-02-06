use crate::indicators::Indicator;
use polars::prelude::*;
use std::error::Error;

pub struct Rsi {
    period: usize,
}

impl Rsi {
    pub fn new() -> Self {
        // 从环境变量读取参数，使用默认值 14 作为后备
        let period = std::env::var("RSI_PERIOD")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(14);
        
        Self { period }
    }
}

impl Indicator for Rsi {
    fn name(&self) -> &str {
        "rsi"
    }
    
    fn calculate(&self, df: &DataFrame) -> Result<DataFrame, Box<dyn Error + Send + Sync>> {
        // RSI 计算逻辑:
        // 1. 计算价格变化：当前价格 - 前一日价格
        // 2. 分离上涨和下跌：上涨为正，下跌为绝对值
        // 3. 计算平均上涨和平均下跌（使用 Wilder's Smoothing，即 EMA）
        // 4. RS = 平均上涨 / 平均下跌
        // 5. RSI = 100 - (100 / (1 + RS))
        
        let lazy_df = df.clone().lazy();
        
        // Wilder's Smoothing 的 alpha = 1 / period
        let alpha = 1.0 / (self.period as f64);
        
        let result = lazy_df
            // 计算价格变化：当前价格 - 前一日价格
            .with_columns([
                (col("adj_close") - col("adj_close").shift(lit(1))).alias("price_change"),
            ])
            // 分离上涨和下跌
            .with_columns([
                // 上涨幅度：正值保留，负值设为 0
                when(col("price_change").gt(lit(0.0)))
                    .then(col("price_change"))
                    .otherwise(lit(0.0))
                    .alias("gain"),
                // 下跌幅度：正值设为 0，负值取绝对值
                when(col("price_change").lt(lit(0.0)))
                    .then(-col("price_change"))
                    .otherwise(lit(0.0))
                    .alias("loss"),
            ])
            // 计算平均上涨和平均下跌（使用 Wilder's Smoothing/EMA）
            .with_columns([
                col("gain")
                    .ewm_mean(EWMOptions {
                        alpha,
                        adjust: false,
                        bias: false,
                        min_periods: self.period,
                        ignore_nulls: false,
                    })
                    .alias("avg_gain"),
                col("loss")
                    .ewm_mean(EWMOptions {
                        alpha,
                        adjust: false,
                        bias: false,
                        min_periods: self.period,
                        ignore_nulls: false,
                    })
                    .alias("avg_loss"),
            ])
            // 计算 RS 和 RSI
            .with_columns([
                // RS = 平均上涨 / 平均下跌
                when(col("avg_loss").eq(lit(0.0)))
                    .then(lit(100.0)) // 平均下跌为 0 时，RSI = 100
                    .otherwise(col("avg_gain") / col("avg_loss"))
                    .alias("rs"),
            ])
            .with_columns([
                // RSI = 100 - (100 / (1 + RS))
                (lit(100.0) - (lit(100.0) / (lit(1.0) + col("rs")))).alias("rsi"),
            ])
            // 移除中间计算列，只保留最终的 rsi 列
            .drop([
                "price_change",
                "gain",
                "loss",
                "avg_gain",
                "avg_loss",
                "rs",
            ])
            .collect()?;
        
        Ok(result)
    }
}