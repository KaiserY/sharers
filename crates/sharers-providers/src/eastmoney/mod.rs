//! Eastmoney-backed endpoint implementations.

mod kline;
mod spot;

pub use kline::{
    Adjust, FundEtfHist, MinutePeriod, Period, StockZhAHist, StockZhAHistMinEm, StockZhIndexDailyEm,
};
pub use spot::{
    FundEtfSpotEm, FundLofSpotEm, IndexSpotCategory, StockBjASpotEm, StockBoardConceptNameEm,
    StockBoardIndustryNameEm, StockShASpotEm, StockSzASpotEm, StockZhASpotEm, StockZhIndexSpotEm,
};
