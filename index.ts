import WebSocket from "ws";
import { createClient } from "@clickhouse/client";
import axios from "axios";
import dotenv from "dotenv"; // Import dotenv

// Load environment variables from .env file
dotenv.config();

// --- Configuration ---
// Now we prioritize the process.env variables, falling back to defaults if missing
const CLICKHOUSE_HOST = process.env.CLICKHOUSE_HOST || "http://localhost:8123";
const CLICKHOUSE_USER = process.env.CLICKHOUSE_USER || "default";
const CLICKHOUSE_PASSWORD = process.env.CLICKHOUSE_PASSWORD || "";
const CLICKHOUSE_DB = process.env.CLICKHOUSE_DB || "default";

// Polymarket Endpoints
const WS_ENDPOINT = "wss://ws-subscriptions-clob.polymarket.com/ws/market";
const GAMMA_API = "https://gamma-api.polymarket.com/markets";
const MARKET_SLUG_PREFIX =
  process.env.MARKET_SLUG_PREFIX || "btc-updown-15m-";
const MARKET_INTERVAL_SECONDS =
  Number(process.env.MARKET_INTERVAL_SECONDS || "900") || 900;
const MARKET_POLL_INTERVAL_MS =
  Number(process.env.MARKET_POLL_INTERVAL_MS || "10000") || 10000;
const MARKET_SWITCH_GRACE_SECONDS =
  Number(process.env.MARKET_SWITCH_GRACE_SECONDS || "30") || 30;

// --- ClickHouse Setup ---
const clickhouse = createClient({
  url: CLICKHOUSE_HOST,
  username: CLICKHOUSE_USER,
  password: CLICKHOUSE_PASSWORD,
  database: CLICKHOUSE_DB,
});

const TABLES = {
  BOOK: "polymarket_book",
  BOOK_LEVELS: "polymarket_book_levels",
  PRICE_CHANGE: "polymarket_price_change",
  TICK_SIZE_CHANGE: "polymarket_tick_size_change",
  LAST_TRADE_PRICE: "polymarket_last_trade_price",
  BEST_BID_ASK: "polymarket_best_bid_ask",
  NEW_MARKET: "polymarket_new_market",
  NEW_MARKET_EVENT_MESSAGE: "polymarket_new_market_event_message",
  MARKET_RESOLVED: "polymarket_market_resolved",
  MARKET_RESOLVED_EVENT_MESSAGE: "polymarket_market_resolved_event_message",
} as const;

async function initClickHouse() {
  console.log("🔌 Connecting to ClickHouse...");

  const createTableQueries = [
    `
    CREATE TABLE IF NOT EXISTS ${TABLES.BOOK} (
        timestamp_ms UInt64,
        event_time DateTime64(3) MATERIALIZED toDateTime64(timestamp_ms / 1000, 3),
        asset_id String,
        market String,
        market_name String,
        book_hash String,
        bids_count UInt32,
        asks_count UInt32
    )
    ENGINE = MergeTree()
    ORDER BY (timestamp_ms, market, asset_id)
    `,
    `
    CREATE TABLE IF NOT EXISTS ${TABLES.BOOK_LEVELS} (
        timestamp_ms UInt64,
        event_time DateTime64(3) MATERIALIZED toDateTime64(timestamp_ms / 1000, 3),
        asset_id String,
        market String,
        market_name String,
        book_hash String,
        side LowCardinality(String),
        price Float64,
        size Float64
    )
    ENGINE = MergeTree()
    ORDER BY (timestamp_ms, market, asset_id, side, price)
    `,
    `
    CREATE TABLE IF NOT EXISTS ${TABLES.PRICE_CHANGE} (
        timestamp_ms UInt64,
        event_time DateTime64(3) MATERIALIZED toDateTime64(timestamp_ms / 1000, 3),
        market String,
        market_name String,
        asset_id String,
        price Float64,
        size Float64,
        side LowCardinality(String),
        hash String,
        best_bid Nullable(Float64),
        best_ask Nullable(Float64)
    )
    ENGINE = MergeTree()
    ORDER BY (timestamp_ms, market, asset_id)
    `,
    `
    CREATE TABLE IF NOT EXISTS ${TABLES.TICK_SIZE_CHANGE} (
        timestamp_ms UInt64,
        event_time DateTime64(3) MATERIALIZED toDateTime64(timestamp_ms / 1000, 3),
        asset_id String,
        market String,
        market_name String,
        old_tick_size Float64,
        new_tick_size Float64,
        side LowCardinality(String)
    )
    ENGINE = MergeTree()
    ORDER BY (timestamp_ms, market, asset_id)
    `,
    `
    CREATE TABLE IF NOT EXISTS ${TABLES.LAST_TRADE_PRICE} (
        timestamp_ms UInt64,
        event_time DateTime64(3) MATERIALIZED toDateTime64(timestamp_ms / 1000, 3),
        asset_id String,
        market String,
        market_name String,
        price Float64,
        size Float64,
        side LowCardinality(String),
        fee_rate_bps Nullable(Int32)
    )
    ENGINE = MergeTree()
    ORDER BY (timestamp_ms, market, asset_id)
    `,
    `
    CREATE TABLE IF NOT EXISTS ${TABLES.BEST_BID_ASK} (
        timestamp_ms UInt64,
        event_time DateTime64(3) MATERIALIZED toDateTime64(timestamp_ms / 1000, 3),
        asset_id String,
        market String,
        market_name String,
        best_bid Nullable(Float64),
        best_ask Nullable(Float64),
        spread Nullable(Float64)
    )
    ENGINE = MergeTree()
    ORDER BY (timestamp_ms, market, asset_id)
    `,
    `
    CREATE TABLE IF NOT EXISTS ${TABLES.NEW_MARKET} (
        timestamp_ms UInt64,
        event_time DateTime64(3) MATERIALIZED toDateTime64(timestamp_ms / 1000, 3),
        market_id String,
        market String,
        market_name String,
        slug String,
        question String,
        description String,
        assets_ids Array(String),
        outcomes Array(String)
    )
    ENGINE = MergeTree()
    ORDER BY (timestamp_ms, market_id)
    `,
    `
    CREATE TABLE IF NOT EXISTS ${TABLES.NEW_MARKET_EVENT_MESSAGE} (
        timestamp_ms UInt64,
        event_time DateTime64(3) MATERIALIZED toDateTime64(timestamp_ms / 1000, 3),
        market_id String,
        market String,
        market_name String,
        event_message_id String,
        ticker String,
        slug String,
        title String,
        description String
    )
    ENGINE = MergeTree()
    ORDER BY (timestamp_ms, market_id)
    `,
    `
    CREATE TABLE IF NOT EXISTS ${TABLES.MARKET_RESOLVED} (
        timestamp_ms UInt64,
        event_time DateTime64(3) MATERIALIZED toDateTime64(timestamp_ms / 1000, 3),
        market_id String,
        market String,
        market_name String,
        slug String,
        question String,
        description String,
        assets_ids Array(String),
        outcomes Array(String),
        winning_asset_id String,
        winning_outcome String
    )
    ENGINE = MergeTree()
    ORDER BY (timestamp_ms, market_id)
    `,
    `
    CREATE TABLE IF NOT EXISTS ${TABLES.MARKET_RESOLVED_EVENT_MESSAGE} (
        timestamp_ms UInt64,
        event_time DateTime64(3) MATERIALIZED toDateTime64(timestamp_ms / 1000, 3),
        market_id String,
        market String,
        market_name String,
        event_message_id String,
        ticker String,
        slug String,
        title String,
        description String
    )
    ENGINE = MergeTree()
    ORDER BY (timestamp_ms, market_id)
    `,
  ];

  for (const query of createTableQueries) {
    await clickhouse.command({ query });
  }

  console.log("✅ ClickHouse tables are ready.");
}

type MarketInfo = {
  slug: string;
  startEpoch: number;
  tokenIds: string[];
  id: string;
  name: string;
};

const toStringValue = (value: unknown) =>
  value === null || value === undefined ? "" : String(value);
const toFloat = (value: unknown) => {
  const num = Number(value);
  return Number.isFinite(num) ? num : 0;
};
const toFloatOrNull = (value: unknown) => {
  const num = Number(value);
  return Number.isFinite(num) ? num : null;
};
const toIntOrNull = (value: unknown) => {
  const num = Number(value);
  return Number.isFinite(num) ? Math.trunc(num) : null;
};
const parseTimestampMs = (value: unknown) => {
  if (typeof value === "number" && Number.isFinite(value)) {
    return Math.trunc(value);
  }
  if (typeof value === "string") {
    const num = Number(value);
    if (Number.isFinite(num)) {
      return Math.trunc(num);
    }
  }
  return Date.now();
};

const parseTokenIds = (value: unknown): string[] => {
  if (Array.isArray(value)) {
    return value.map(toStringValue).filter(Boolean);
  }
  if (typeof value === "string") {
    try {
      const parsed = JSON.parse(value);
      if (Array.isArray(parsed)) {
        return parsed.map(toStringValue).filter(Boolean);
      }
    } catch {
      return [];
    }
  }
  return [];
};

const parseMarketStart = (slug: string): number | null => {
  const parts = slug.split("-");
  const last = parts[parts.length - 1];
  const start = Number(last);
  return Number.isFinite(start) ? Math.trunc(start) : null;
};

const buildMarketSlugFromStart = (startEpoch: number) =>
  `${MARKET_SLUG_PREFIX}${startEpoch}`;

const getCurrentSlotStart = () => {
  const nowSeconds = Math.floor(Date.now() / 1000);
  return (
    Math.floor(nowSeconds / MARKET_INTERVAL_SECONDS) * MARKET_INTERVAL_SECONDS
  );
};

const isMarketResolved = (market: any) => {
  if (!market || typeof market !== "object") return false;
  const resolvedFlags = [
    market.resolved,
    market.isResolved,
    market.is_resolved,
    market.closed,
    market.isClosed,
    market.is_closed,
  ];
  if (resolvedFlags.some((value) => value === true)) return true;
  const status = String(market.status || "").toLowerCase();
  return (
    status.includes("resolved") ||
    status.includes("closed") ||
    status.includes("settled")
  );
};

async function fetchMarketBySlug(slug: string): Promise<MarketInfo | null> {
  try {
    const response = await axios.get(GAMMA_API, { params: { slug } });
    const markets = response.data;

    if (!Array.isArray(markets) || markets.length === 0) {
      return null;
    }

    const market = markets[0];
    if (isMarketResolved(market)) {
      return null;
    }

    const tokenIds = parseTokenIds(market.clobTokenIds ?? market.clob_token_ids);
    if (tokenIds.length === 0) {
      return null;
    }

    const marketSlug = toStringValue(market.slug) || slug;
    const startEpoch = parseMarketStart(marketSlug) ?? getCurrentSlotStart();

    return {
      slug: marketSlug,
      startEpoch,
      tokenIds,
      id: toStringValue(market.id ?? market.market_id ?? market.marketId),
      name: toStringValue(
        market.title ?? market.question ?? marketSlug ?? "btc-updown-15m",
      ),
    };
  } catch (error) {
    console.error("❌ Failed to fetch market via REST API:", error);
    return null;
  }
}

// --- Main Application ---
async function start() {
  await initClickHouse();

  // Buffers to batch inserts (ClickHouse prefers batches over single row inserts)
  const buffers: Record<string, any[]> = Object.fromEntries(
    Object.values(TABLES).map((table) => [table, []]),
  );
  const BATCH_SIZE = 25;
  const FLUSH_INTERVAL = 2000; // 2 seconds

  let currentMarket: MarketInfo | null = null;
  let desiredMarketSlug: string | null = null;
  let ws: WebSocket | null = null;
  let connectionId = 0;
  let switching = false;

  const resolveMarketName = (message: any, marketInfo?: MarketInfo | null) =>
    toStringValue(message?.slug) || marketInfo?.slug || "";

  const resolveMarketId = (message: any) =>
    toStringValue(message?.id ?? message?.market_id ?? message?.marketId);

  const setDesiredMarketSlug = (slug: string, reason: string) => {
    if (desiredMarketSlug === slug) return;
    desiredMarketSlug = slug;
    console.log(`🔁 Next market target (${reason}): ${slug}`);
  };

  const flushTable = async (table: string) => {
    if (buffers[table].length === 0) return;
    const currentBatch = buffers[table];
    buffers[table] = [];

    try {
      await clickhouse.insert({
        table,
        values: currentBatch,
        format: "JSONEachRow",
      });
      console.log(`💾 Inserted ${currentBatch.length} rows into ${table}`);
    } catch (err) {
      console.error(`❌ ClickHouse Insert Error (${table}):`, err);
      buffers[table] = currentBatch.concat(buffers[table]);
    }
  };

  const flushAll = async () => {
    await Promise.all(Object.keys(buffers).map((table) => flushTable(table)));
  };

  // Set up periodic flushing
  setInterval(() => {
    void flushAll();
  }, FLUSH_INTERVAL);

  const scheduleNextMarketFrom = (startEpoch: number, reason: string) => {
    const nextStart = startEpoch + MARKET_INTERVAL_SECONDS;
    setDesiredMarketSlug(buildMarketSlugFromStart(nextStart), reason);
  };

  const handleMessage = (data: WebSocket.Data, marketInfo: MarketInfo) => {
    try {
      const message = JSON.parse(data.toString());
      const eventType = message.event_type;
      const marketName = resolveMarketName(message, marketInfo);

      if (eventType === "book") {
        const timestampMs = parseTimestampMs(message.timestamp);
        const assetId = toStringValue(message.asset_id);
        const market = toStringValue(message.market);
        const bookHash = toStringValue(message.hash);
        const bids = Array.isArray(message.bids)
          ? message.bids
          : Array.isArray(message.buys)
            ? message.buys
            : [];
        const asks = Array.isArray(message.asks)
          ? message.asks
          : Array.isArray(message.sells)
            ? message.sells
            : [];

        buffers[TABLES.BOOK].push({
          timestamp_ms: timestampMs,
          asset_id: assetId,
          market,
          market_name: marketName,
          book_hash: bookHash,
          bids_count: bids.length,
          asks_count: asks.length,
        });

        for (const level of bids) {
          buffers[TABLES.BOOK_LEVELS].push({
            timestamp_ms: timestampMs,
            asset_id: assetId,
            market,
            market_name: marketName,
            book_hash: bookHash,
            side: "BID",
            price: toFloat(level?.price),
            size: toFloat(level?.size),
          });
        }

        for (const level of asks) {
          buffers[TABLES.BOOK_LEVELS].push({
            timestamp_ms: timestampMs,
            asset_id: assetId,
            market,
            market_name: marketName,
            book_hash: bookHash,
            side: "ASK",
            price: toFloat(level?.price),
            size: toFloat(level?.size),
          });
        }
      } else if (eventType === "price_change") {
        const timestampMs = parseTimestampMs(message.timestamp);
        const market = toStringValue(message.market);
        const priceChanges = Array.isArray(message.price_changes)
          ? message.price_changes
          : message.asset_id
            ? [message]
            : [];

        for (const change of priceChanges) {
          buffers[TABLES.PRICE_CHANGE].push({
            timestamp_ms: timestampMs,
            market,
            market_name: marketName,
            asset_id: toStringValue(change?.asset_id),
            price: toFloat(change?.price),
            size: toFloat(change?.size),
            side: toStringValue(change?.side),
            hash: toStringValue(change?.hash),
            best_bid: toFloatOrNull(change?.best_bid),
            best_ask: toFloatOrNull(change?.best_ask),
          });
        }
      } else if (eventType === "tick_size_change") {
        buffers[TABLES.TICK_SIZE_CHANGE].push({
          timestamp_ms: parseTimestampMs(message.timestamp),
          asset_id: toStringValue(message.asset_id),
          market: toStringValue(message.market),
          market_name: marketName,
          old_tick_size: toFloat(message.old_tick_size),
          new_tick_size: toFloat(message.new_tick_size),
          side: toStringValue(message.side),
        });
      } else if (eventType === "last_trade_price") {
        buffers[TABLES.LAST_TRADE_PRICE].push({
          timestamp_ms: parseTimestampMs(message.timestamp),
          asset_id: toStringValue(message.asset_id),
          market: toStringValue(message.market),
          market_name: marketName,
          price: toFloat(message.price),
          size: toFloat(message.size),
          side: toStringValue(message.side),
          fee_rate_bps: toIntOrNull(message.fee_rate_bps),
        });
      } else if (eventType === "best_bid_ask") {
        buffers[TABLES.BEST_BID_ASK].push({
          timestamp_ms: parseTimestampMs(message.timestamp),
          asset_id: toStringValue(message.asset_id),
          market: toStringValue(message.market),
          market_name: marketName,
          best_bid: toFloatOrNull(message.best_bid),
          best_ask: toFloatOrNull(message.best_ask),
          spread: toFloatOrNull(message.spread),
        });
      } else if (eventType === "new_market") {
        const timestampMs = parseTimestampMs(message.timestamp);
        const marketId = toStringValue(message.id);
        const market = toStringValue(message.market);
        const assetsIds = Array.isArray(message.assets_ids)
          ? message.assets_ids.map(toStringValue)
          : Array.isArray(message.asset_ids)
            ? message.asset_ids.map(toStringValue)
            : [];
        const outcomes = Array.isArray(message.outcomes)
          ? message.outcomes.map(toStringValue)
          : [];

        buffers[TABLES.NEW_MARKET].push({
          timestamp_ms: timestampMs,
          market_id: marketId,
          market,
          market_name: marketName,
          slug: toStringValue(message.slug),
          question: toStringValue(message.question),
          description: toStringValue(message.description),
          assets_ids: assetsIds,
          outcomes,
        });

        if (message.event_message) {
          buffers[TABLES.NEW_MARKET_EVENT_MESSAGE].push({
            timestamp_ms: timestampMs,
            market_id: marketId,
            market,
            market_name: marketName,
            event_message_id: toStringValue(message.event_message.id),
            ticker: toStringValue(message.event_message.ticker),
            slug: toStringValue(message.event_message.slug),
            title: toStringValue(message.event_message.title),
            description: toStringValue(message.event_message.description),
          });
        }
      } else if (eventType === "market_resolved") {
        const timestampMs = parseTimestampMs(message.timestamp);
        const marketId = toStringValue(message.id);
        const market = toStringValue(message.market);
        const assetsIds = Array.isArray(message.assets_ids)
          ? message.assets_ids.map(toStringValue)
          : Array.isArray(message.asset_ids)
            ? message.asset_ids.map(toStringValue)
            : [];
        const outcomes = Array.isArray(message.outcomes)
          ? message.outcomes.map(toStringValue)
          : [];

        buffers[TABLES.MARKET_RESOLVED].push({
          timestamp_ms: timestampMs,
          market_id: marketId,
          market,
          market_name: marketName,
          slug: toStringValue(message.slug),
          question: toStringValue(message.question),
          description: toStringValue(message.description),
          assets_ids: assetsIds,
          outcomes,
          winning_asset_id: toStringValue(message.winning_asset_id),
          winning_outcome: toStringValue(message.winning_outcome),
        });

        if (message.event_message) {
          buffers[TABLES.MARKET_RESOLVED_EVENT_MESSAGE].push({
            timestamp_ms: timestampMs,
            market_id: marketId,
            market,
            market_name: marketName,
            event_message_id: toStringValue(message.event_message.id),
            ticker: toStringValue(message.event_message.ticker),
            slug: toStringValue(message.event_message.slug),
            title: toStringValue(message.event_message.title),
            description: toStringValue(message.event_message.description),
          });
        }

        const resolvedSlug = toStringValue(message.slug);
        const resolvedId = resolveMarketId(message);
        if (
          (resolvedSlug && resolvedSlug === marketInfo.slug) ||
          (resolvedId && marketInfo.id && resolvedId === marketInfo.id)
        ) {
          scheduleNextMarketFrom(marketInfo.startEpoch, "market_resolved");
        }
      }

      // Flush if buffer is full
      for (const table of Object.keys(buffers)) {
        if (buffers[table].length >= BATCH_SIZE) {
          void flushTable(table);
        }
      }
    } catch (err) {
      console.error("Error parsing message:", err);
    }
  };

  const connectToMarket = async (marketInfo: MarketInfo, reason: string) => {
    if (switching) return;
    switching = true;

    try {
      if (
        currentMarket?.slug === marketInfo.slug &&
        ws &&
        ws.readyState === WebSocket.OPEN
      ) {
        return;
      }

      currentMarket = marketInfo;
      desiredMarketSlug = marketInfo.slug;
      connectionId += 1;
      const localConnectionId = connectionId;

      if (ws) {
        ws.removeAllListeners();
        try {
          ws.close();
        } catch (err) {
          console.warn("⚠️ Failed to close previous WebSocket:", err);
        }
      }

      console.log(`🟢 Connecting to ${marketInfo.slug} (${reason})`);
      const wsRef = new WebSocket(WS_ENDPOINT);
      ws = wsRef;

      wsRef.on("open", () => {
        if (localConnectionId !== connectionId) return;
        const subscriptionMessage = {
          assets_ids: [...marketInfo.tokenIds],
          type: "market",
        };
        wsRef.send(JSON.stringify(subscriptionMessage));
        console.log(
          `📡 Subscribed to ${marketInfo.slug} (${marketInfo.tokenIds.join(
            ", ",
          )})`,
        );
      });

      wsRef.on("message", (data: WebSocket.Data) => {
        if (localConnectionId !== connectionId) return;
        handleMessage(data, marketInfo);
      });

      wsRef.on("error", (err) => {
        if (localConnectionId !== connectionId) return;
        console.error("WebSocket Error:", err);
      });

      wsRef.on("close", () => {
        if (localConnectionId !== connectionId) return;
        console.log("🔴 WebSocket Connection Closed");
      });
    } finally {
      switching = false;
    }
  };

  const ensureDesiredMarket = async () => {
    if (switching) return;
    if (!desiredMarketSlug) {
      setDesiredMarketSlug(buildMarketSlugFromStart(getCurrentSlotStart()), "init");
    }

    if (
      currentMarket?.slug === desiredMarketSlug &&
      ws &&
      ws.readyState === WebSocket.OPEN
    ) {
      return;
    }

    if (!desiredMarketSlug) return;
    const marketInfo = await fetchMarketBySlug(desiredMarketSlug);
    if (!marketInfo) {
      console.log(`⏳ Waiting for market ${desiredMarketSlug} to be available...`);
      return;
    }

    await connectToMarket(marketInfo, "poll");
  };

  const checkTimeBoundary = () => {
    if (!currentMarket) return;
    const nowSeconds = Math.floor(Date.now() / 1000);
    const nextStart = currentMarket.startEpoch + MARKET_INTERVAL_SECONDS;
    if (nowSeconds >= nextStart + MARKET_SWITCH_GRACE_SECONDS) {
      scheduleNextMarketFrom(currentMarket.startEpoch, "time_boundary");
    }
  };

  const initialSlug = buildMarketSlugFromStart(getCurrentSlotStart());
  setDesiredMarketSlug(initialSlug, "startup");
  await ensureDesiredMarket();

  setInterval(() => {
    void ensureDesiredMarket();
    checkTimeBoundary();
  }, MARKET_POLL_INTERVAL_MS);
}

start().catch(console.error);
