//! Eastmoney-backed endpoint implementations.

mod kline;
mod spot;

pub use kline::{
    Adjust, FundEtfHist, MinutePeriod, Period, StockZhAHist, StockZhAHistMinEm, StockZhIndexDailyEm,
};
pub use spot::{
    FundEtfSpotEm, FundLofSpotEm, IndexSpotCategory, StockBjASpotEm, StockBoardConceptConsEm,
    StockBoardConceptNameEm, StockBoardIndustryConsEm, StockBoardIndustryNameEm, StockCyASpotEm,
    StockKcASpotEm, StockNewASpotEm, StockShASpotEm, StockSzASpotEm, StockZhASpotEm, StockZhAStEm,
    StockZhAStopEm, StockZhAbComparisonEm, StockZhBSpotEm, StockZhIndexSpotEm,
};
