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

// --- Helper: Get a Valid Token ID ---
// We need a real Asset/Token ID to subscribe to. We fetch a popular active one.
async function getActiveTokenId(market: string): Promise<string[] | null> {
  try {
    const response = await axios.get(GAMMA_API + `?slug=${market}`);
    const markets = response.data;

    let tokenIds: string[] = [];
    // Find the first market with a token
    if (markets.length > 0) {
      tokenIds = JSON.parse(markets[0].clobTokenIds);
    }
    console.log(`🎯 Targeted Market: "${markets[0].title}"`);
    console.log(`🔑 Token IDs: ${tokenIds}`);
    return tokenIds;
  } catch (error) {
    console.error("❌ Failed to fetch active markets via REST API");
  }
  return null;
}

// --- Main Application ---
async function start() {
  await initClickHouse();

  const tokenIds = await getActiveTokenId("btc-updown-4h-1770555600");
  if (!tokenIds) {
    console.error(
      "Could not find an active token ID to subscribe to. Exiting.",
    );
    process.exit(1);
  }

  const ws = new WebSocket(WS_ENDPOINT);

  // Buffers to batch inserts (ClickHouse prefers batches over single row inserts)
  const buffers: Record<string, any[]> = Object.fromEntries(
    Object.values(TABLES).map((table) => [table, []]),
  );
  const BATCH_SIZE = 25;
  const FLUSH_INTERVAL = 2000; // 2 seconds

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

  ws.on("open", () => {
    console.log("🟢 WebSocket Connected");

    // Subscription Payload
    const subscriptionMessage = {
      assets_ids: [...tokenIds],
      type: "market",
    };
    console.log(subscriptionMessage);

    ws.send(JSON.stringify(subscriptionMessage));
    console.log(`📡 Subscribed to asset: ${tokenIds}`);
  });

  ws.on("message", (data: WebSocket.Data) => {
    try {
      const message = JSON.parse(data.toString());
      const eventType = message.event_type;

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
          book_hash: bookHash,
          bids_count: bids.length,
          asks_count: asks.length,
        });

        for (const level of bids) {
          buffers[TABLES.BOOK_LEVELS].push({
            timestamp_ms: timestampMs,
            asset_id: assetId,
            market,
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
          old_tick_size: toFloat(message.old_tick_size),
          new_tick_size: toFloat(message.new_tick_size),
          side: toStringValue(message.side),
        });
      } else if (eventType === "last_trade_price") {
        buffers[TABLES.LAST_TRADE_PRICE].push({
          timestamp_ms: parseTimestampMs(message.timestamp),
          asset_id: toStringValue(message.asset_id),
          market: toStringValue(message.market),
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
            event_message_id: toStringValue(message.event_message.id),
            ticker: toStringValue(message.event_message.ticker),
            slug: toStringValue(message.event_message.slug),
            title: toStringValue(message.event_message.title),
            description: toStringValue(message.event_message.description),
          });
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
  });

  ws.on("error", (err) => {
    console.error("WebSocket Error:", err);
  });

  ws.on("close", () => {
    console.log("🔴 WebSocket Connection Closed");
    // In production, add reconnection logic here
  });
}

start().catch(console.error);
