use clap::{Parser, Subcommand, ValueEnum};
use polars::prelude::*;
use std::error::Error;
use std::io::{ErrorKind, Write};
use std::sync::Arc;
use std::time::Duration;
use time::{macros::format_description, Date, OffsetDateTime};
use tokio::sync::Semaphore;
use yahoo_finance_api as yahoo;
use stock_frame::indicators;

#[derive(Parser)]
#[command(name = "stock-frame")]
#[command(version = "0.1.0")]
#[command(about = "A stock data retrieval tool with concurrency and rate limiting", long_about = None)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Fetch stock data
    Fetch {
        /// Stock symbols (e.g., AAPL MSFT NVDA)
        #[arg(short, long, value_delimiter = ',', num_args = 1..)]
        symbols: Vec<String>,

        /// Data interval to fetch
        #[arg(short, long, value_enum, default_value_t = IntervalType::Daily)]
        interval: IntervalType,

        /// Start date (YYYY-MM-DD)
        #[arg(long)]
        start: Option<String>,

        /// End date (YYYY-MM-DD). Defaults to now.
        #[arg(long)]
        end: Option<String>,

        /// file path containing stock symbols (one per line)
        #[arg(short, long)]
        file: Option<String>,
        
        /// Maximum number of concurrent fetch tasks
        #[arg(long, default_value_t = 10)]
        concurrency: usize,
    },
    /// Retry failed stock data fetches from retry.log
    Retry {
        /// Data interval to fetch
        #[arg(short, long, value_enum, default_value_t = IntervalType::Daily)]
        interval: IntervalType,

        /// Start date (YYYY-MM-DD)
        #[arg(long)]
        start: Option<String>,

        /// End date (YYYY-MM-DD). Defaults to now.
        #[arg(long)]
        end: Option<String>,
    },
    /// Calculate technical indicators
    Indicator {
        /// Indicator types to calculate (e.g., macd bollinger)
        #[arg(short, long, value_delimiter = ' ', num_args = 1..)]
        r#type: Vec<String>,

        /// Calculate for specific symbols only (optional)
        #[arg(short, long, value_delimiter = ',', num_args = 1..)]
        symbols: Option<Vec<String>>,

        /// Data interval to use when reading history (daily or minutes)
        #[arg(short, long, value_enum, default_value_t = IntervalType::Daily)]
        interval: IntervalType,
    },

}

#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, ValueEnum, Debug)]
enum IntervalType {
    Daily,
    Minutes,
    All,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let cli = Cli::parse();

    match &cli.command {
        Commands::Fetch {
            symbols,
            interval,
            start,
            end,
            file,
            concurrency,
        } => {
            // Parse dates
            let start_date = parse_date_option(start.as_deref())?;
            let end_date = parse_date_option(end.as_deref())?.unwrap_or_else(OffsetDateTime::now_utc);

            // Combine symbols from args and file
            let mut all_symbols = symbols.clone();
            
            if let Some(file_path) = file {
                // Try to read as our specific CSV format first
                let csv_symbols = extract_symbols_from_csv(&file_path);
                
                match csv_symbols {
                    Ok(extracted) => {
                        println!("Detected structured CSV. Extracted {} symbols based on filters.", extracted.len());
                        all_symbols.extend(extracted);
                    }
                    Err(_) => {
                        // Fallback to simple line-based reading
                         let file_content = std::fs::read_to_string(file_path).map_err(|e| Box::new(e) as Box<dyn Error + Send + Sync>)?;
                        for line in file_content.lines() {
                            let s = line.trim();
                            if !s.is_empty() {
                                all_symbols.push(s.to_string());
                            }
                        }
                    }
                }
            }
            
            // Deduplicate
            all_symbols.sort();
            all_symbols.dedup();

            if all_symbols.is_empty() {
                println!("No symbols provided. Use --symbols or --file.");
                return Ok(());
            }

            println!(
                "Processing {} unique symbols with concurrency {}...",
                all_symbols.len(),
                concurrency
            );

            // Semaphore for concurrency limit (configurable via --concurrency)
            let semaphore = Arc::new(Semaphore::new(*concurrency));
            
            let mut handles = vec![];

            for symbol in all_symbols {
                let symbol = symbol.clone();
                let interval = *interval;
                let sem = semaphore.clone();
                let start = start_date;
                let end = end_date;

                let handle = tokio::spawn(async move {
                    // Acquire permit
                    let _permit = sem.acquire().await.unwrap();
                    
                    println!("[{}] Processing...", symbol);

                    let result = process_symbol(&symbol, interval, start, end).await;

                    // Rate limiting: Sleep 1s after request to be nice to API
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    
                    if let Err(e) = result {
                        eprintln!("[{}] Error: {}", symbol, e);
                        append_retry_symbol(&symbol);
                    } else {
                        println!("[{}] Done.", symbol);
                    }
                });
                handles.push(handle);
            }

            // Wait for all tasks
            for handle in handles {
                let _ = handle.await;
            }
        }
        Commands::Retry {
            interval,
            start,
            end,
        } => {
            // Parse dates
            let start_date = parse_date_option(start.as_deref())?;
            let end_date = parse_date_option(end.as_deref())?.unwrap_or_else(OffsetDateTime::now_utc);

            let mut symbols = read_retry_symbols("retry.log")?;

            if symbols.is_empty() {
                println!("No symbols found in retry.log. Nothing to retry.");
                return Ok(());
            }

            // Deduplicate
            symbols.sort();
            symbols.dedup();

            println!("Retrying {} symbols from retry.log...", symbols.len());

            let mut failed_again: Vec<String> = Vec::new();

            for symbol in symbols.iter() {
                println!("[{}] Retrying...", symbol);

                let result = process_symbol(symbol, *interval, start_date, end_date).await;

                tokio::time::sleep(Duration::from_secs(1)).await;

                if let Err(e) = result {
                    eprintln!("[{}] Error on retry: {}", symbol, e);
                    failed_again.push(symbol.clone());
                } else {
                    println!("[{}] Done on retry.", symbol);
                }
            }

            write_retry_symbols("retry.log", &failed_again)?;
        }
        Commands::Indicator { r#type, symbols, interval } => {
            process_indicator(r#type.clone(), symbols.clone(), *interval).await?;
        }
    }

    Ok(())
}

fn extract_symbols_from_csv(file_path: &str) -> Result<Vec<String>, Box<dyn Error + Send + Sync>> {
    let df = CsvReadOptions::default()
        .with_has_header(true)
        .try_into_reader_with_file_path(Some(file_path.into()))?
        .finish()?;

    // Check if required columns exist to identify this as the target CSV type
    let has_columns = df.column("Market Category").is_ok()
        && df.column("ETF").is_ok()
        && df.column("NextShares").is_ok()
        && df.column("Test Issue").is_ok()
        && df.column("Symbol").is_ok();

    if !has_columns {
        return Err("Not the expected CSV format".into());
    }

    // Filter conditions:
    // Market Category IN ('Q', 'G', 'S')
    // AND ETF = 'N'
    // AND NextShares = 'N'
    // AND Test Issue = 'N'
    
    // Manual filter to avoid IsIn trait issues
    let category = df.column("Market Category")?.str()?;
    let etf = df.column("ETF")?.str()?;
    let next_shares = df.column("NextShares")?.str()?;
    let test_issue = df.column("Test Issue")?.str()?;
    let symbols_col = df.column("Symbol")?.str()?;

    let mut symbols = Vec::new();

    for i in 0..category.len() {
        let cat = category.get(i);
        let e = etf.get(i);
        let ns = next_shares.get(i);
        let ti = test_issue.get(i);
        
        let valid_cat = match cat {
            Some("Q") | Some("G") | Some("S") => true,
            _ => false,
        };

        if valid_cat 
            && e == Some("N") 
            && ns == Some("N") 
            && ti == Some("N") 
        {
            if let Some(sym) = symbols_col.get(i) {
                symbols.push(sym.to_string());
            }
        }
    }
    
    Ok(symbols)
}
// Delete the old implementation functions that are now unused if any

fn parse_date_option(date_str: Option<&str>) -> Result<Option<OffsetDateTime>, Box<dyn Error + Send + Sync>> {
    match date_str {
        Some(s) => {
            let format = format_description!("[year]-[month]-[day]");
            let date = Date::parse(s, &format)?;
            let dt = date.with_hms(0, 0, 0)?.assume_utc();
            Ok(Some(dt))
        }
        None => Ok(None),
    }
}

/// Append a failed symbol to retry.log (one symbol per line).
fn append_retry_symbol(symbol: &str) {
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open("retry.log")
    {
        if let Err(e) = writeln!(file, "{}", symbol) {
            eprintln!("Failed to write to retry.log for {}: {}", symbol, e);
        }
    } else {
        eprintln!("Failed to open retry.log for appending.");
    }
}

/// Read symbols from retry.log, ignoring empty lines.
fn read_retry_symbols(path: &str) -> Result<Vec<String>, Box<dyn Error + Send + Sync>> {
    let content = match std::fs::read_to_string(path) {
        Ok(c) => c,
        Err(e) => {
            if e.kind() == ErrorKind::NotFound {
                return Ok(Vec::new());
            }
            return Err(Box::new(e));
        }
    };

    let mut symbols = Vec::new();
    for line in content.lines() {
        let s = line.trim();
        if !s.is_empty() {
            symbols.push(s.to_string());
        }
    }
    Ok(symbols)
}

/// Overwrite retry.log with the remaining failed symbols.
fn write_retry_symbols(path: &str, symbols: &[String]) -> Result<(), Box<dyn Error + Send + Sync>> {
    if symbols.is_empty() {
        // If no symbols remain, remove the file (if it exists)
        let _ = std::fs::remove_file(path);
        return Ok(());
    }

    let mut file = std::fs::File::create(path)?;
    for sym in symbols {
        writeln!(file, "{}", sym)?;
    }
    Ok(())
}

async fn process_symbol(
    symbol: &str,
    interval: IntervalType,
    start_opt: Option<OffsetDateTime>,
    end: OffsetDateTime,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let provider = yahoo::YahooConnector::new()?;

    // Determine subdirectory, suffix and api_interval
    let (api_interval, subdir, suffix) = match interval {
        IntervalType::Daily => ("1d", "daily", "_daily"),
        IntervalType::Minutes => ("1m", "minutes", "_minutes"),
        IntervalType::All => return Err("Interval 'All' not supported for single process call".into()),
    };

    // Ensure output directory exists for the specific interval
    let history_subdir = format!("history/{}", subdir);
    std::fs::create_dir_all(&history_subdir)?;

    let file_path = format!("{}/{}{}.csv", history_subdir, symbol.to_uppercase(), suffix);
    let path = std::path::Path::new(&file_path);
    
    let mut start = start_opt;
    let mut should_append = false;

    // Check if file exists to support incremental fetch
    if path.exists() {
        if let Ok(df) = CsvReadOptions::default()
            .with_has_header(true)
            .try_into_reader_with_file_path(Some(path.into()))
            .and_then(|r| r.finish()) 
        {
            if let Ok(ts_col) = df.column("timestamp") {
                if let Some(last_ts_str) = ts_col.str()?.get(ts_col.len() - 1) {
                    // unexpected format? fallback to overwriting or default start
                    let format = format_description!("[year]-[month]-[day] [hour]:[minute]:[second]");
                    if let Ok(last_dt) = time::PrimitiveDateTime::parse(last_ts_str, &format) { 
                         // Successfully parsed last timestamp
                         // We want data strictly AFTER this. Yahoo API 'start' is inclusive usually, 
                         // so we might get duplicates if we are not careful.
                         // But we can just use this as start and handle overlap or trust API/user.
                         // Ideally add 1 second or similar if minute data, or 1 day if daily.
                         
                         let last_offset = last_dt.assume_utc();
                         let next_start = match interval {
                             IntervalType::Daily => last_offset + time::Duration::days(1),
                             IntervalType::Minutes => last_offset + time::Duration::minutes(1),
                             _ => last_offset,
                         };
                         
                         if next_start < end {
                             start = Some(next_start);
                             should_append = true;
                             // println!("[{}] Incremental fetch from {}", symbol, next_start);
                         } else {
                             println!("[{}] Data up to date.", symbol);
                             return Ok(());
                         }
                    }
                }
            }
        }
    }

    // Default start logic if not appending
    if start.is_none() {
         if interval == IntervalType::Daily {
             // Default start for daily: at most 100 years back to satisfy Yahoo API limits
             let max_span_days: i64 = 365 * 100;
             start = Some(end - time::Duration::days(max_span_days));
         } else if interval == IntervalType::Minutes {
             // Default start for minutes: 7 days ago
             start = Some(end - time::Duration::days(6));
         }
    }
    
    let mut start = start.unwrap();

    // Clamp daily range to maximum 100 years (Yahoo API constraint)
    if interval == IntervalType::Daily {
        let max_span_days: i64 = 365 * 100;
        let oldest_allowed = end - time::Duration::days(max_span_days);
        if start < oldest_allowed {
            start = oldest_allowed;
        }
    }

    // Validation for Minutes: Max 7 days range
    if interval == IntervalType::Minutes {
        let diff = end - start;
        if diff.whole_days() > 7 {
            // Warn or cap? User might be doing incremental fetch of small gap, which is fine.
            // But if they ask for 30 days gap, API will fail. 
            // We enforce API limit here.
             return Err(format!("Minute data range cannot exceed 7 days (Requested: {} days)", diff.whole_days()).into());
        }
    }

    fetch_and_save(&provider, symbol, start, end, api_interval, suffix, should_append, &file_path).await?;

    Ok(())
}

async fn fetch_and_save(
    provider: &yahoo::YahooConnector,
    symbol: &str,
    start: OffsetDateTime,
    end: OffsetDateTime,
    api_interval: &str,
    _suffix: &str,
    append: bool,
    file_path: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let response = provider.get_quote_history_interval(symbol, start, end, api_interval).await;
    
    // Handle error gracefully (e.g. no data for this range or API range limits)
    let response = match response {
        Ok(r) => r,
        Err(e) => {
            let msg = e.to_string();
            if msg.contains("404")
                || msg.contains("empty")
                || msg.contains("Unprocessable Entity")
                || msg.contains("Only 100 years worth of day granularity data are allowed")
            {
                println!("[{}] No data for requested range: {}", symbol, msg);
                return Ok(());
            }
            return Err(e.into());
        }
    };
    
    let quotes = response.quotes()?;
    if quotes.is_empty() {
        println!("[{}] No quotes returned.", symbol);
        return Ok(());
    }

    // Prepare Columns & Timestamp Formatting
    let mut timestamps_str = vec![];
    let mut opens = vec![];
    let mut highs = vec![];
    let mut lows = vec![];
    let mut closes = vec![];
    let mut volumes = vec![];
    let mut adj_closes = vec![];

    let format = format_description!("[year]-[month]-[day] [hour]:[minute]:[second]");

    for q in quotes {
        let ts_val = q.timestamp as i64;
        let dt = OffsetDateTime::from_unix_timestamp(ts_val)?;
        let dt_str = dt.format(&format)?;

        timestamps_str.push(dt_str);
        opens.push(q.open);
        highs.push(q.high);
        lows.push(q.low);
        closes.push(q.close);
        volumes.push(q.volume as f64);
        adj_closes.push(q.adjclose);
    }

    let mut df = df!(
        "timestamp" => timestamps_str,
        "open" => opens,
        "high" => highs,
        "low" => lows,
        "close" => closes,
        "volume" => volumes,
        "adj_close" => adj_closes
    )?;

    // Write to file
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .append(append)
        .truncate(!append) // If not appending, overwrite (truncate)
        .open(file_path)?;

    CsvWriter::new(&mut file)
        .include_header(!append) // No header if appending
        .finish(&mut df)?;

    Ok(())
}

async fn process_indicator(
    indicator_types: Vec<String>,
    symbols: Option<Vec<String>>,
    interval: IntervalType,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    // 加载 .env 配置
    dotenv::dotenv().ok();
    
    // 验证指标类型
    let mut indicator_instances = Vec::new();
    let mut valid_types = Vec::new();
    
    for indicator_type in &indicator_types {
        if let Some(indicator) = indicators::create_indicator(indicator_type) {
            indicator_instances.push(indicator);
            valid_types.push(indicator_type.clone());
        } else {
            eprintln!("Warning: Unknown indicator type '{}'. Skipping.", indicator_type);
        }
    }
    
    if indicator_instances.is_empty() {
        return Err("No valid indicator types specified. Available: macd, bollinger".into());
    }
    
    println!("Calculating indicators: {}", valid_types.join(", "));
    
    let mut files = vec![];

    let history_dir_str = match interval {
        IntervalType::Daily => "history/daily",
        IntervalType::Minutes => "history/minutes",
        IntervalType::All => {
            return Err("Interval 'All' not supported for indicator calculation".into());
        }
    };

    let history_dir = std::path::Path::new(history_dir_str);
    
    if !history_dir.exists() {
        return Err(format!("History directory '{}' not found within current directory.", history_dir_str).into());
    }

    std::fs::create_dir_all("indicator")?;

    for entry in std::fs::read_dir(history_dir)? {
        let entry = entry?;
        let path = entry.path();
        
        if path.extension().and_then(|s| s.to_str()) == Some("csv") {
            let file_name = path.file_stem().and_then(|s| s.to_str()).unwrap_or_default();
            
            if let Some(ref target_symbols) = symbols {
                let matches = target_symbols.iter().any(|sym| {
                    file_name.starts_with(&sym.to_uppercase()) 
                });
                if !matches {
                    continue;
                }
            }
            files.push(path);
        }
    }

    println!("Detected {} files for indicator calculation...", files.len());

    let semaphore = Arc::new(Semaphore::new(10));
    let mut handles = vec![];

    for file_path in files {
        let sem = semaphore.clone();
        let indicators_ref = indicator_types.clone();
        let interval_str = match interval {
            IntervalType::Daily => "daily",
            IntervalType::Minutes => "minutes",
            _ => "daily",
        };
        
        let handle = tokio::spawn(async move {
            let _permit = sem.acquire().await.unwrap();
            
            let file_name = file_path.file_name().unwrap().to_string_lossy().to_string();
            let file_stem = file_path.file_stem().unwrap().to_string_lossy().to_string();
            
            // Remove existing _daily or _minutes suffix from file_stem
            let base_symbol = file_stem.strip_suffix("_daily")
                .or_else(|| file_stem.strip_suffix("_minutes"))
                .unwrap_or(&file_stem);
            
            println!("Processing {}...", file_name);

            // 读取原始数据
            let df = match CsvReadOptions::default()
                .with_has_header(true)
                .try_into_reader_with_file_path(Some(file_path.clone()))
                .and_then(|r| r.finish())
            {
                Ok(d) => d,
                Err(e) => {
                    eprintln!("Error reading {}: {}", file_name, e);
                    return;
                }
            };

            // 逐个计算指标并合并
            let mut result_df = df.clone();
            let mut existing_column_names: Vec<String> = result_df.get_column_names().iter().map(|s| s.to_string()).collect();
            
            for indicator_type in &indicators_ref {
                if let Some(indicator) = indicators::create_indicator(indicator_type) {
                    match indicator.calculate(&result_df) {
                        Ok(indicator_df) => {
                            // 获取新计算的指标列（排除原始列）
                            let new_columns = indicator_df.get_columns().to_vec();
                            
                            // 只添加原始数据中没有的列（即指标列）
                            for col in new_columns {
                                let col_name = col.name().to_string();
                                if !existing_column_names.contains(&col_name) {
                                    if let Err(e) = result_df.insert_column(result_df.width(), col.clone()) {
                                        eprintln!("Error adding column {}: {}", col.name(), e);
                                    } else {
                                        // 成功添加后，更新已存在列名列表
                                        existing_column_names.push(col_name);
                                    }
                                }
                            }
                            println!("  Calculated {} for {}", indicator.name(), file_name);
                        }
                        Err(e) => {
                            eprintln!("Error calculating {} for {}: {}", indicator.name(), file_name, e);
                        }
                    }
                }
            }

            // 保存合并后的文件，使用interval作为后缀
            let output_file_name = format!("{}_{}.csv", base_symbol, interval_str);
            let output_path = format!("indicator/{}", output_file_name);
            
            match std::fs::File::create(&output_path) {
                Ok(mut file) => {
                    if let Err(e) = CsvWriter::new(&mut file).finish(&mut result_df) {
                        eprintln!("Error saving {}: {}", output_file_name, e);
                    } else {
                        println!("  Saved all indicators to {}", output_file_name);
                    }
                }
                Err(e) => {
                    eprintln!("Error creating file {}: {}", output_file_name, e);
                }
            }
        });
        handles.push(handle);
    }

    for handle in handles {
        let _ = handle.await;
    }

    Ok(())
}