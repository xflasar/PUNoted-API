import logging
from typing import List, Optional, Dict, Any
import asyncpg

logger = logging.getLogger(__name__)

SQL_GET_PIVOTED_MARKET_DATA = """
WITH parsed_brokers AS (
    SELECT 
        brokermaterialid,
        SPLIT_PART(ticker, '.', 1) AS material_ticker,
        SPLIT_PART(ticker, '.', 2) AS exchange_code,
        priceaverage, askamount, askprice, bidamount, bidprice,
        traded,
        xata_updatedat
    FROM cx_brokers
    WHERE ticker IS NOT NULL AND POSITION('.' IN ticker) > 0
      AND ($2::text IS NULL OR $2::text = '' OR SPLIT_PART(ticker, '.', 1) = SPLIT_PART($2::text, '.', 1) OR brokermaterialid = $2::text)
),
history_stats AS (
    SELECT
        SPLIT_PART(ticker, '.', 1) AS material_ticker,
        SPLIT_PART(ticker, '.', 2) AS exchange_code,
        ROUND(COALESCE(AVG(px) FILTER (WHERE ts >= NOW() - INTERVAL '7 days'), 0)::numeric, 2) AS avg_7d,
        ROUND(COALESCE(AVG(px) FILTER (WHERE ts >= NOW() - INTERVAL '30 days'), 0)::numeric, 2) AS avg_30d
    FROM (
        SELECT 
            ticker,
            COALESCE(priceaverage, askprice, bidprice, price) AS px,
            snapshot_at AS ts
        FROM cx_brokers_history
        WHERE snapshot_at >= NOW() - INTERVAL '30 days'
          AND COALESCE(priceaverage, askprice, bidprice, price) IS NOT NULL
          AND COALESCE(priceaverage, askprice, bidprice, price) > 0
          AND ($2::text IS NULL OR $2::text = '' OR SPLIT_PART(ticker, '.', 1) = SPLIT_PART($2::text, '.', 1) OR brokermaterialid = $2::text)
        
        UNION ALL
        
        SELECT 
            ticker,
            COALESCE(priceaverage, askprice, bidprice, price) AS px,
            COALESCE(xata_updatedat, NOW()) AS ts
        FROM cx_brokers
        WHERE COALESCE(priceaverage, askprice, bidprice, price) IS NOT NULL
          AND COALESCE(priceaverage, askprice, bidprice, price) > 0
          AND ($2::text IS NULL OR $2::text = '' OR SPLIT_PART(ticker, '.', 1) = SPLIT_PART($2::text, '.', 1) OR brokermaterialid = $2::text)
    ) combined
    GROUP BY 1, 2
),
mm_totals AS (
    SELECT 
        pb.material_ticker,
        COALESCE(SUM(b.priceamount), 0) AS mm_buy_sum,
        COALESCE(SUM(s.priceamount), 0) AS mm_sell_sum
    FROM parsed_brokers pb
    LEFT JOIN cx_brokers_buy_orders b 
        ON pb.brokermaterialid = b.brokermaterialid 
       AND b.tradername = 'Insitor Cooperative Market Maker'
    LEFT JOIN cx_brokers_sell_orders s 
        ON pb.brokermaterialid = s.brokermaterialid 
       AND s.tradername = 'Insitor Cooperative Market Maker'
    GROUP BY pb.material_ticker
),
sell_depth AS (
    SELECT
        pb.brokermaterialid,
        COALESCE(SUM(s.amount) FILTER (
            WHERE s.amount > 0
              AND s.priceamount > 0
              AND (
                  s.tradername = 'Insitor Cooperative Market Maker'
                  OR COALESCE(NULLIF(hs.avg_7d, 0), NULLIF(hs.avg_30d, 0), NULLIF(pb.priceaverage, 0), NULLIF(pb.askprice, 0)) IS NULL
                  OR s.priceamount <= COALESCE(NULLIF(hs.avg_7d, 0), NULLIF(hs.avg_30d, 0), NULLIF(pb.priceaverage, 0), NULLIF(pb.askprice, 0)) * 2.5
              )
        ), 0) AS real_ask_depth,
        COALESCE(SUM(s.amount) FILTER (
            WHERE s.amount > 0
              AND s.priceamount > 0
              AND s.tradername IS DISTINCT FROM 'Insitor Cooperative Market Maker'
              AND COALESCE(NULLIF(hs.avg_7d, 0), NULLIF(hs.avg_30d, 0), NULLIF(pb.priceaverage, 0), NULLIF(pb.askprice, 0)) IS NOT NULL
              AND s.priceamount > COALESCE(NULLIF(hs.avg_7d, 0), NULLIF(hs.avg_30d, 0), NULLIF(pb.priceaverage, 0), NULLIF(pb.askprice, 0)) * 2.5
        ), 0) AS filtered_ask_amt
    FROM parsed_brokers pb
    LEFT JOIN history_stats hs
        ON pb.material_ticker = hs.material_ticker
       AND pb.exchange_code = hs.exchange_code
    LEFT JOIN cx_brokers_sell_orders s
        ON pb.brokermaterialid = s.brokermaterialid
    GROUP BY pb.brokermaterialid
)
SELECT
    pb.material_ticker AS "Ticker",
    COALESCE(mm.mm_buy_sum, 0) AS "MMBuy",
    COALESCE(mm.mm_sell_sum, 0) AS "MMSell",
    
    -- AI1
    MAX(CASE WHEN pb.exchange_code = 'AI1' THEN pb.priceaverage END) AS "AI1-Average",
    MAX(CASE WHEN hs.exchange_code = 'AI1' THEN hs.avg_7d END) AS "AI1-7dAvg",
    MAX(CASE WHEN hs.exchange_code = 'AI1' THEN hs.avg_30d END) AS "AI1-30dAvg",
    MAX(CASE WHEN pb.exchange_code = 'AI1' THEN pb.askamount END) AS "AI1-AskAmt",
    MAX(CASE WHEN pb.exchange_code = 'AI1' THEN pb.askprice END) AS "AI1-AskPrice",
    MAX(CASE WHEN pb.exchange_code = 'AI1' THEN pb.askamount END) AS "AI1-AskAvail",
    MAX(CASE WHEN pb.exchange_code = 'AI1' THEN pb.bidamount END) AS "AI1-BidAmt",
    MAX(CASE WHEN pb.exchange_code = 'AI1' THEN pb.bidprice END) AS "AI1-BidPrice",
    MAX(CASE WHEN pb.exchange_code = 'AI1' THEN pb.bidamount END) AS "AI1-BidAvail",
    MAX(CASE WHEN pb.exchange_code = 'AI1' THEN pb.traded END) AS "AI1-Traded",
    MAX(CASE WHEN pb.exchange_code = 'AI1' THEN sd.real_ask_depth END) AS "AI1-AskDepth",
    MAX(CASE WHEN pb.exchange_code = 'AI1' THEN sd.filtered_ask_amt END) AS "AI1-FilteredAskAmt",
    
    -- CI1
    MAX(CASE WHEN pb.exchange_code = 'CI1' THEN pb.priceaverage END) AS "CI1-Average",
    MAX(CASE WHEN hs.exchange_code = 'CI1' THEN hs.avg_7d END) AS "CI1-7dAvg",
    MAX(CASE WHEN hs.exchange_code = 'CI1' THEN hs.avg_30d END) AS "CI1-30dAvg",
    MAX(CASE WHEN pb.exchange_code = 'CI1' THEN pb.askamount END) AS "CI1-AskAmt",
    MAX(CASE WHEN pb.exchange_code = 'CI1' THEN pb.askprice END) AS "CI1-AskPrice",
    MAX(CASE WHEN pb.exchange_code = 'CI1' THEN pb.askamount END) AS "CI1-AskAvail",
    MAX(CASE WHEN pb.exchange_code = 'CI1' THEN pb.bidamount END) AS "CI1-BidAmt",
    MAX(CASE WHEN pb.exchange_code = 'CI1' THEN pb.bidprice END) AS "CI1-BidPrice",
    MAX(CASE WHEN pb.exchange_code = 'CI1' THEN pb.bidamount END) AS "CI1-BidAvail",
    MAX(CASE WHEN pb.exchange_code = 'CI1' THEN pb.traded END) AS "CI1-Traded",
    MAX(CASE WHEN pb.exchange_code = 'CI1' THEN sd.real_ask_depth END) AS "CI1-AskDepth",
    MAX(CASE WHEN pb.exchange_code = 'CI1' THEN sd.filtered_ask_amt END) AS "CI1-FilteredAskAmt",
    
    -- CI2
    MAX(CASE WHEN pb.exchange_code = 'CI2' THEN pb.priceaverage END) AS "CI2-Average",
    MAX(CASE WHEN hs.exchange_code = 'CI2' THEN hs.avg_7d END) AS "CI2-7dAvg",
    MAX(CASE WHEN hs.exchange_code = 'CI2' THEN hs.avg_30d END) AS "CI2-30dAvg",
    MAX(CASE WHEN pb.exchange_code = 'CI2' THEN pb.askamount END) AS "CI2-AskAmt",
    MAX(CASE WHEN pb.exchange_code = 'CI2' THEN pb.askprice END) AS "CI2-AskPrice",
    MAX(CASE WHEN pb.exchange_code = 'CI2' THEN pb.askamount END) AS "CI2-AskAvail",
    MAX(CASE WHEN pb.exchange_code = 'CI2' THEN pb.bidamount END) AS "CI2-BidAmt",
    MAX(CASE WHEN pb.exchange_code = 'CI2' THEN pb.bidprice END) AS "CI2-BidPrice",
    MAX(CASE WHEN pb.exchange_code = 'CI2' THEN pb.bidamount END) AS "CI2-BidAvail",
    MAX(CASE WHEN pb.exchange_code = 'CI2' THEN pb.traded END) AS "CI2-Traded",
    MAX(CASE WHEN pb.exchange_code = 'CI2' THEN sd.real_ask_depth END) AS "CI2-AskDepth",
    MAX(CASE WHEN pb.exchange_code = 'CI2' THEN sd.filtered_ask_amt END) AS "CI2-FilteredAskAmt",
    
    -- NC1
    MAX(CASE WHEN pb.exchange_code = 'NC1' THEN pb.priceaverage END) AS "NC1-Average",
    MAX(CASE WHEN hs.exchange_code = 'NC1' THEN hs.avg_7d END) AS "NC1-7dAvg",
    MAX(CASE WHEN hs.exchange_code = 'NC1' THEN hs.avg_30d END) AS "NC1-30dAvg",
    MAX(CASE WHEN pb.exchange_code = 'NC1' THEN pb.askamount END) AS "NC1-AskAmt",
    MAX(CASE WHEN pb.exchange_code = 'NC1' THEN pb.askprice END) AS "NC1-AskPrice",
    MAX(CASE WHEN pb.exchange_code = 'NC1' THEN pb.askamount END) AS "NC1-AskAvail",
    MAX(CASE WHEN pb.exchange_code = 'NC1' THEN pb.bidamount END) AS "NC1-BidAmt",
    MAX(CASE WHEN pb.exchange_code = 'NC1' THEN pb.bidprice END) AS "NC1-BidPrice",
    MAX(CASE WHEN pb.exchange_code = 'NC1' THEN pb.bidamount END) AS "NC1-BidAvail",
    MAX(CASE WHEN pb.exchange_code = 'NC1' THEN pb.traded END) AS "NC1-Traded",
    MAX(CASE WHEN pb.exchange_code = 'NC1' THEN sd.real_ask_depth END) AS "NC1-AskDepth",
    MAX(CASE WHEN pb.exchange_code = 'NC1' THEN sd.filtered_ask_amt END) AS "NC1-FilteredAskAmt",
    
    -- NC2
    MAX(CASE WHEN pb.exchange_code = 'NC2' THEN pb.priceaverage END) AS "NC2-Average",
    MAX(CASE WHEN hs.exchange_code = 'NC2' THEN hs.avg_7d END) AS "NC2-7dAvg",
    MAX(CASE WHEN hs.exchange_code = 'NC2' THEN hs.avg_30d END) AS "NC2-30dAvg",
    MAX(CASE WHEN pb.exchange_code = 'NC2' THEN pb.askamount END) AS "NC2-AskAmt",
    MAX(CASE WHEN pb.exchange_code = 'NC2' THEN pb.askprice END) AS "NC2-AskPrice",
    MAX(CASE WHEN pb.exchange_code = 'NC2' THEN pb.askamount END) AS "NC2-AskAvail",
    MAX(CASE WHEN pb.exchange_code = 'NC2' THEN pb.bidamount END) AS "NC2-BidAmt",
    MAX(CASE WHEN pb.exchange_code = 'NC2' THEN pb.bidprice END) AS "NC2-BidPrice",
    MAX(CASE WHEN pb.exchange_code = 'NC2' THEN pb.bidamount END) AS "NC2-BidAvail",
    MAX(CASE WHEN pb.exchange_code = 'NC2' THEN pb.traded END) AS "NC2-Traded",
    MAX(CASE WHEN pb.exchange_code = 'NC2' THEN sd.real_ask_depth END) AS "NC2-AskDepth",
    MAX(CASE WHEN pb.exchange_code = 'NC2' THEN sd.filtered_ask_amt END) AS "NC2-FilteredAskAmt",
    
    -- IC1
    MAX(CASE WHEN pb.exchange_code = 'IC1' THEN pb.priceaverage END) AS "IC1-Average",
    MAX(CASE WHEN hs.exchange_code = 'IC1' THEN hs.avg_7d END) AS "IC1-7dAvg",
    MAX(CASE WHEN hs.exchange_code = 'IC1' THEN hs.avg_30d END) AS "IC1-30dAvg",
    MAX(CASE WHEN pb.exchange_code = 'IC1' THEN pb.askamount END) AS "IC1-AskAmt",
    MAX(CASE WHEN pb.exchange_code = 'IC1' THEN pb.askprice END) AS "IC1-AskPrice",
    MAX(CASE WHEN pb.exchange_code = 'IC1' THEN pb.askamount END) AS "IC1-AskAvail",
    MAX(CASE WHEN pb.exchange_code = 'IC1' THEN pb.bidamount END) AS "IC1-BidAmt",
    MAX(CASE WHEN pb.exchange_code = 'IC1' THEN pb.bidprice END) AS "IC1-BidPrice",
    MAX(CASE WHEN pb.exchange_code = 'IC1' THEN pb.bidamount END) AS "IC1-BidAvail",
    MAX(CASE WHEN pb.exchange_code = 'IC1' THEN pb.traded END) AS "IC1-Traded",
    MAX(CASE WHEN pb.exchange_code = 'IC1' THEN sd.real_ask_depth END) AS "IC1-AskDepth",
    MAX(CASE WHEN pb.exchange_code = 'IC1' THEN sd.filtered_ask_amt END) AS "IC1-FilteredAskAmt",
    
    MAX(pb.xata_updatedat) AS "last_update"
FROM parsed_brokers pb
LEFT JOIN history_stats hs ON pb.material_ticker = hs.material_ticker
LEFT JOIN mm_totals mm ON pb.material_ticker = mm.material_ticker
LEFT JOIN sell_depth sd ON pb.brokermaterialid = sd.brokermaterialid
WHERE ($1::text[] IS NULL OR cardinality($1::text[]) = 0 OR pb.material_ticker = ANY($1::text[]))
  AND ($3::text IS NULL OR $3::text = '' OR pb.exchange_code = UPPER($3) OR pb.material_ticker = UPPER(SPLIT_PART($3, '.', 1)))
GROUP BY pb.material_ticker, mm.mm_buy_sum, mm.mm_sell_sum
ORDER BY pb.material_ticker;
"""


async def fetch_pivoted_market_data(
    db,
    tickers: Optional[List[str]] = None,
    brokermaterialids: Optional[str] = None,
    cx: Optional[str] = None,
) -> List[asyncpg.Record]:
    """Executes the pivoted market data query with lock timeout safety."""
    try:
        async with db.pool.acquire() as con:
            await con.execute("SET lock_timeout = '10s';")

            ticker_list = tickers if tickers else []
            brokermaterialid = brokermaterialids if brokermaterialids else ""
            cx_code = cx if cx else ""

            records = await con.fetch(
                SQL_GET_PIVOTED_MARKET_DATA, ticker_list, brokermaterialid, cx_code
            )
            return records

    except Exception as e:
        logger.error(
            f"Database error fetching pivoted market data: {e}", exc_info=True
        )
        raise
