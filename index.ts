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

async function initClickHouse() {
  console.log("🔌 Connecting to ClickHouse...");

  // Create a table optimized for high-frequency market events
  const createTableQuery = `
    CREATE TABLE IF NOT EXISTS polymarket_ticks (
        event_time DateTime64(3),
        event_type LowCardinality(String),
        asset_id String,
        price Float64,
        size Float64,
        side LowCardinality(String)
    )
    ENGINE = MergeTree()
    ORDER BY (event_type, asset_id, event_time)
    `;

  await clickhouse.command({ query: createTableQuery });
  console.log('✅ Table "polymarket_ticks" is ready.');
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

  const tokenIds = await getActiveTokenId("bitcoin-up-or-down-on-february-8");
  if (!tokenIds) {
    console.error(
      "Could not find an active token ID to subscribe to. Exiting.",
    );
    process.exit(1);
  }

  const ws = new WebSocket(WS_ENDPOINT);

  // Buffer to batch inserts (ClickHouse prefers batches over single row inserts)
  let eventBuffer: any[] = [];
  const BATCH_SIZE = 10;
  const FLUSH_INTERVAL = 2000; // 2 seconds

  // Flush buffer to ClickHouse
  const flushToClickHouse = async () => {
    if (eventBuffer.length === 0) return;

    const currentBatch = [...eventBuffer];
    eventBuffer = []; // Clear buffer immediately

    try {
      await clickhouse.insert({
        table: "polymarket_ticks",
        values: currentBatch,
        format: "JSONEachRow",
      });
      console.log(`💾 Inserted ${currentBatch.length} events to ClickHouse`);
    } catch (err) {
      console.error("❌ ClickHouse Insert Error:", err);
      // Optional: Re-add failed items to buffer or log to file
    }
  };

  // Set up periodic flushing
  setInterval(flushToClickHouse, FLUSH_INTERVAL);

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

      // Handle "price_change" or "last_trade_price" events
      // These map cleanly to our table schema
      if (
        message.event_type === "price_change" ||
        message.event_type === "last_trade_price"
      ) {
        // Polymarket sometimes sends arrays of changes or single objects
        const updates = Array.isArray(message.price_changes)
          ? message.price_changes
          : [message];

        for (const update of updates) {
          // Normalize data for ClickHouse
          const row = {
            event_time: Date.now(), // or parse message.timestamp
            event_type: message.event_type,
            asset_id: update.asset_id || message.asset_id,
            price: parseFloat(update.price || "0"),
            size: parseFloat(update.size || "0"),
            side: update.side || "UNKNOWN",
          };

          console.log(`Tick: [${row.side}] ${row.price} (${row.size})`);
          eventBuffer.push(row);
        }
      }

      // Handle "book" snapshots (Initial load)
      else if (message.event_type === "book") {
        console.log("📘 Received Orderbook Snapshot");
        // You can parse message.bids and message.asks here if needed
      }

      // Flush if buffer is full
      if (eventBuffer.length >= BATCH_SIZE) {
        flushToClickHouse();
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
