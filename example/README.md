# Watch a Rails chat change from SQL

From the repository root, with Docker Compose v2 and port 3000 free:

```sh
cd example
docker compose up
```

The first build downloads Ruby gems and compiles [Kyber v0.1.1](https://github.com/reylosql/kyber/tree/9d96e6d2ef909a47b82af513620fa5b323dd2905) for PostgreSQL 18. Postgres initializes the empty volume with `db/setup.sql`. Rails starts after the database health check passes. Open http://localhost:3000 in a regular and a private window. Wait for **Live**, then send a message from each. Both windows should show both messages without a refresh.

## Change the view without Rails

In another terminal in `example/`, open a database session:

```sh
docker compose exec db psql -U postgres -d chat
```

Run these statements **one at a time** in the same session. Wait for each change in both windows; Kyber can combine closely spaced commits.

```sql
INSERT INTO messages (author, body) VALUES ('SQL', 'Hello from Postgres') RETURNING id \gset
```

A new message appears at the bottom. `\gset` saves its ID in psql.

```sql
UPDATE messages SET body = 'Edited in SQL' WHERE id = :id;
```

The same message changes in place.

```sql
DELETE FROM messages WHERE id = :id;
```

The message disappears. Exit psql with `\q`.

## How it works

`Gemfile` loads the parent gem from `..` and pins the Rails components explicitly. `MessagesChannel` streams the latest 50 rows by descending ID on `default`. The browser checks the three columns, applies positional edits in order, then reverses the rows for display. IDs and the limit are chat rules, not Kyber requirements. A gap or reset starts a new subscription with a fresh nonce (two retries); rejection or error stops it. Reconnecting gets a new snapshot. HTTP posts only insert rows; there are no model broadcasts or refresh queries.

This is a local demo, not an authentication system. Each browser gets a signed guest cookie. All guests share the lobby permission in `rooms`; triggers notify the policy reader when it changes. Rails uses `chat_app`, not the administrator. The database has no published port and the web port binds only to loopback. Do not expose the demo or reuse its passwords. Restarting Rails rotates its signing key; reopen the page for a new identity.

## Optional browser check

With the demo running and Node.js 22+ installed, run from `example/`:

```sh
npm ci
npx playwright install firefox
node --test
```

The test uses two Firefox contexts and a separate Compose psql client. It checks text rendering, posts, SQL changes and reconnection, saves `chat.png` and leaves sample messages in the demo database.

## Stop or reset

Press Ctrl+C, then run `docker compose down`. `docker compose up` reuses the saved messages. To delete this demo's database and start fresh, run `docker compose down -v` followed by `docker compose up`. After changing source files, use `docker compose up --build`.
