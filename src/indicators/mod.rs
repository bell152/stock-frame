pub mod macd;
pub mod bollinger;
pub mod rsi;
pub mod ema;

use polars::prelude::*;
use std::error::Error;

/// 统一的指标 trait
pub trait Indicator: Send + Sync {
    /// 返回指标名称
    fn name(&self) -> &str;
    
    /// 计算指标，传入 DataFrame 返回新的 DataFrame
    fn calculate(&self, df: &DataFrame) -> Result<DataFrame, Box<dyn Error + Send + Sync>>;
}

/// 指标工厂，根据名称创建指标实例
pub fn create_indicator(name: &str) -> Option<Box<dyn Indicator>> {
    match name.to_lowercase().as_str() {
        "macd" => Some(Box::new(macd::Macd::new())),
        "bollinger" => Some(Box::new(bollinger::Bollinger::new())),
        "rsi" => Some(Box::new(rsi::Rsi::new())),
        "ema" => Some(Box::new(ema::Ema::new())),
        _ => None,
    }
}
