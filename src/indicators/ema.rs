use crate::indicators::Indicator;
use polars::prelude::*;
use std::error::Error;

pub struct Ema {
    periods: Vec<usize>,
}

impl Ema {
    pub fn new() -> Self {
        // 从环境变量读取周期，使用默认值 [20, 50] 作为后备
        let periods_env = std::env::var("EMA_PERIODS");
        
        let periods = match periods_env {
            Ok(s) => {
                // 解析逗号分隔的周期列表，例如 "20,50"
                s.split(',')
                    .filter_map(|p| p.trim().parse().ok())
                    .collect()
            }
            Err(_) => vec![20, 50],
        };
        
        Self { periods }
    }
}

impl Indicator for Ema {
    fn name(&self) -> &str {
        "ema"
    }
    
    fn calculate(&self, df: &DataFrame) -> Result<DataFrame, Box<dyn Error + Send + Sync>> {
        // EMA 计算逻辑:
        // EMA = alpha * price + (1 - alpha) * previous_ema
        // 其中 alpha = 2 / (period + 1)
        
        let mut lazy_df = df.clone().lazy();
        
        // 为每个周期计算 EMA
        for period in &self.periods {
            // 计算 alpha: 2 / (period + 1)
            let alpha = 2.0 / (*period as f64 + 1.0);
            let column_name = format!("ema_{}", period);
            
            lazy_df = lazy_df.with_columns([
                col("adj_close")
                    .ewm_mean(EWMOptions {
                        alpha,
                        adjust: true,
                        bias: false,
                        min_periods: *period,
                        ignore_nulls: false,
                    })
                    .alias(&column_name),
            ]);
        }
        
        let result = lazy_df.collect()?;
        
        Ok(result)
    }
}