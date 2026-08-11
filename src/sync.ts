import Database from "better-sqlite3";
import { createInterface } from "node:readline";
import { Readable } from "node:stream";
import { createGunzip } from "node:zlib";
import WebSocket from "ws";

const SNAPSHOT_URL = "https://dupe.fi/api/v1/market/listings/snapshot";
const WEBSOCKET_URL =
  "wss://stream.dupe.fi/api/v1/market/listings/stream";

type Listing = {
  id: string;
  seller_steamid: string;
  [key: string]: unknown;
};

type SnapshotManifest = {
  base_cursor: string;
  row_count: number;
  files: Array<{ url: string }>;
};

type CatalogEvent = {
  type: string;
  cursor: string;
  listing?: Listing;
  listing_id?: string;
  changes?: Record<string, unknown>;
  supplier_steamid?: string;
  api_enabled?: boolean;
};

type EventFrame = {
  type: "events";
  events: CatalogEvent[];
  next_cursor: string;
};

type ApiResponse<T> = {
  success: boolean;
  data?: T;
  error?: string;
};

function env(name: string): string {
  const value = process.env[name]?.trim();
  if (!value) throw new Error(`Missing ${name} in .env`);
  return value;
}

const apiKey = env("DUPE_API_KEY");
const databasePath = process.env.SQLITE_PATH?.trim() || "./catalog.sqlite";
const db = new Database(databasePath);

db.pragma("journal_mode = WAL");
db.exec(`
  CREATE TABLE IF NOT EXISTS listings (
    id TEXT PRIMARY KEY,
    seller_steamid TEXT NOT NULL,
    data TEXT NOT NULL
  );
  CREATE INDEX IF NOT EXISTS listings_seller_steamid
    ON listings (seller_steamid);

  CREATE TABLE IF NOT EXISTS sync_state (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
  );
`);

const getStateStatement = db.prepare(
  "SELECT value FROM sync_state WHERE key = ?",
);
const setStateStatement = db.prepare(`
  INSERT INTO sync_state (key, value) VALUES (?, ?)
  ON CONFLICT (key) DO UPDATE SET value = excluded.value
`);
const upsertListingStatement = db.prepare(`
  INSERT INTO listings (id, seller_steamid, data) VALUES (?, ?, ?)
  ON CONFLICT (id) DO UPDATE SET
    seller_steamid = excluded.seller_steamid,
    data = excluded.data
`);
const getListingStatement = db.prepare(
  "SELECT data FROM listings WHERE id = ?",
);

function getState(key: string): string | undefined {
  return (getStateStatement.get(key) as { value: string } | undefined)?.value;
}

function setState(key: string, value: string): void {
  setStateStatement.run(key, value);
}

function saveListing(listing: Listing): void {
  upsertListingStatement.run(
    listing.id,
    listing.seller_steamid,
    JSON.stringify(listing),
  );
}

function applyEvent(event: CatalogEvent): void {
  if (event.type === "listing.upserted" && event.listing) {
    saveListing(event.listing);
  } else if (event.type === "listing.updated" && event.listing_id) {
    const row = getListingStatement.get(event.listing_id) as
      | { data: string }
      | undefined;
    if (row) {
      const listing = JSON.parse(row.data) as Listing;
      Object.assign(listing, event.changes);
      saveListing(listing);
    }
  } else if (event.type === "listing.deleted" && event.listing_id) {
    db.prepare("DELETE FROM listings WHERE id = ?").run(event.listing_id);
  } else if (
    event.type === "supplier.visibility" &&
    event.supplier_steamid
  ) {
    if (event.api_enabled === false) {
      db.prepare("DELETE FROM listings WHERE seller_steamid = ?").run(
        event.supplier_steamid,
      );
    } else {
      setState("snapshot_status", "waiting");
    }
  } else if (
    event.type === "snapshot.ready" &&
    getState("snapshot_status") === "waiting"
  ) {
    setState("snapshot_status", "ready");
  }
}

const applyFrame = db.transaction((frame: EventFrame) => {
  for (const event of frame.events) applyEvent(event);
  setState("cursor", frame.next_cursor);
});

const insertBatch = db.transaction((listings: Listing[]) => {
  for (const listing of listings) saveListing(listing);
});

function needsSnapshot(): boolean {
  return !getState("cursor") || getState("snapshot_status") === "ready";
}

async function fetchManifest(): Promise<SnapshotManifest> {
  const response = await fetch(SNAPSHOT_URL, {
    headers: { Authorization: `Bearer ${apiKey}` },
  });
  const result = (await response.json()) as ApiResponse<SnapshotManifest>;

  if (response.status === 202) {
    throw new Error("The snapshot is being built. Run the script again shortly.");
  }
  if (!response.ok || !result.success || !result.data) {
    throw new Error(result.error ?? `Snapshot request failed (${response.status})`);
  }
  return result.data;
}

async function importSnapshot(manifest: SnapshotManifest): Promise<void> {
  db.transaction(() => {
    db.prepare("DELETE FROM listings").run();
    db.prepare("DELETE FROM sync_state WHERE key = 'cursor'").run();
  })();

  let imported = 0;
  for (const [index, file] of manifest.files.entries()) {
    const response = await fetch(file.url);
    if (!response.ok || !response.body) {
      throw new Error(`Snapshot shard ${index + 1} failed (${response.status})`);
    }

    const lines = createInterface({
      input: Readable.fromWeb(
        response.body as unknown as import("node:stream/web").ReadableStream,
      ).pipe(createGunzip()),
      crlfDelay: Infinity,
    });
    let batch: Listing[] = [];

    for await (const line of lines) {
      if (!line) continue;
      batch.push(JSON.parse(line) as Listing);
      if (batch.length === 1_000) {
        insertBatch(batch);
        imported += batch.length;
        batch = [];
      }
    }
    insertBatch(batch);
    imported += batch.length;
    console.log(`Imported shard ${index + 1}/${manifest.files.length}`);
  }

  if (imported !== manifest.row_count) {
    throw new Error(`Expected ${manifest.row_count} listings, imported ${imported}`);
  }
}

function openFeed(onEvents: (frame: EventFrame) => void) {
  const socket = new WebSocket(WEBSOCKET_URL, {
    headers: { Authorization: `Bearer ${apiKey}` },
  });
  let cursorExpired = false;

  const hello = new Promise<void>((resolve, reject) => {
    socket.once("error", reject);
    socket.once("close", () => reject(new Error("WebSocket closed")));
    socket.on("message", (raw) => {
      const message = JSON.parse(raw.toString()) as Record<string, unknown>;
      if (message.type === "hello") resolve();
      else if (message.type === "events") {
        onEvents(message as unknown as EventFrame);
      } else if (message.type === "error" && message.code === "cursor_expired") {
        cursorExpired = true;
      }
    });
  });

  const closed = new Promise<void>((resolve) => socket.once("close", resolve));
  return { socket, hello, closed, cursorExpired: () => cursorExpired };
}

async function bootstrap(): Promise<void> {
  let buffering = true;
  const bufferedFrames: EventFrame[] = [];
  let feed = openFeed((frame) => {
    if (buffering) bufferedFrames.push(frame);
    else {
      applyFrame(frame);
      if (needsSnapshot()) feed.socket.close();
    }
  });

  try {
    const [manifest] = await Promise.all([fetchManifest(), feed.hello]);
    feed.socket.send(
      JSON.stringify({ type: "subscribe", cursor: manifest.base_cursor }),
    );

    console.log(`Importing ${manifest.row_count.toLocaleString()} listings...`);
    await importSnapshot(manifest);

    db.transaction(() => {
      setState("cursor", manifest.base_cursor);
      db.prepare("DELETE FROM sync_state WHERE key = 'snapshot_status'").run();
      for (const frame of bufferedFrames) {
        for (const event of frame.events) applyEvent(event);
        setState("cursor", frame.next_cursor);
      }
    })();
    buffering = false;

    console.log(`Snapshot complete: ${manifest.row_count.toLocaleString()} listings`);
    if (needsSnapshot()) feed.socket.close();
    await feed.closed;
  } catch (error) {
    feed.socket.close();
    throw error;
  }
}

async function follow(): Promise<void> {
  let feed = openFeed((frame) => {
    applyFrame(frame);
    if (needsSnapshot()) feed.socket.close();
  });

  await feed.hello;
  feed.socket.send(
    JSON.stringify({ type: "subscribe", cursor: getState("cursor") }),
  );
  console.log(`Following events after cursor ${getState("cursor")}`);
  await feed.closed;

  if (feed.cursorExpired()) {
    db.prepare("DELETE FROM sync_state WHERE key = 'cursor'").run();
    console.log("The saved cursor expired; requesting a new snapshot.");
  }
}

async function syncCatalogue(): Promise<void> {
  console.log(`Using SQLite database ${databasePath}`);
  while (true) {
    const snapshotRequired = needsSnapshot();
    try {
      if (snapshotRequired) await bootstrap();
      else await follow();
    } catch (error) {
      if (snapshotRequired) throw error;
      console.error(error instanceof Error ? error.message : error);
    }
    await new Promise((resolve) => setTimeout(resolve, 2_000));
  }
}

process.once("SIGINT", () => {
  console.log("\nStopped.");
  db.close();
  process.exit(0);
});

syncCatalogue().catch((error: unknown) => {
  console.error(error instanceof Error ? error.message : error);
  process.exitCode = 1;
});
