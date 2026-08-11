# Dupe V1 API listing catalogue sync example

Example that downloads the Dupe.fi listing catalogue and keeps
it synchronized with the WebSocket feed. Listings and the replay cursor are
stored in a local SQLite file.

## Setup

```bash
npm install
cp .env.example .env
```

Fill in `.env`:

```env
DUPE_API_KEY=your_dupe_api_key
SQLITE_PATH=./catalog.sqlite
```

## Run

```bash
npm run sync
```

The first run opens the WebSocket, requests a snapshot, imports it, and then
applies every event after the snapshot cursor. Later runs continue from the
cursor saved in SQLite and do not request another snapshot unless one is
required. Keep the SQLite file between runs because snapshot requests are
limited to three per day.

Each row in `listings` contains the listing id, `seller_steamid`, and the full
API listing object as JSON in `data`:

```sql
SELECT id, json_extract(data, '$.hash_name'), json_extract(data, '$.price')
FROM listings
LIMIT 10;
```

Stop the process with Ctrl+C. Applied events and the cursor are committed in the
same SQLite transaction, so running the script again safely resumes the feed.
