# kyber-rails

Stream a bounded, ordered Active Record query to its Action Cable subscriber. Kyber supplies both the initial result and later committed states. There is no Rails snapshot query, model broadcast, per-message authorization query or polling of the relation. Intermediate commits can coalesce; this is a live view, not an event log.

Try the [Rails chat example](example/README.md) with Docker Compose and watch SQL edits appear in two browsers.

## Install and configure

Use the unpacked source locally in your Gemfile:

```ruby
gem "kyber-rails", path: "../kyber-rails-0.1.0", require: "kyber-rails"
gem "json", "~> 2.21" # Rails 8.1.1 JSON API
```

Run `bundle install`. The tested combination is Ruby 4.0.9, Rails 8.1.1, pg 1.6.3 and PostgreSQL 18.7 on Linux. Rails internals are version-sensitive. Build and install [Kyber v0.1.1](https://github.com/reylosql/kyber/tree/9d96e6d2ef909a47b82af513620fa5b323dd2905) against the matching server, not a moving branch. Set `wal_level=logical`, provision replication slots and workers, bound and monitor retained WAL, then have the administrator run `CREATE EXTENSION kyber` in the application database. Both extension and runtime versions must be 0.1.1.

Use one direct PostgreSQL primary, default writing pool, explicit host, database and username, fixed login, UTF8, UTC, ISO/MDY and `schema_search_path: public`. No session overrides, transaction pooling, replica, sharding or request-specific roles. Lock down schema creation and Kyber functions. Use a non-superuser without BYPASSRLS, with SELECT only on necessary columns and access to Kyber version, subscribe, next and unsubscribe. See `test/support/database.rb` in the source for concrete grants, fixture tables and triggers. The gem does not install them. Protect database and Cable logs; SQL, identifiers and messages can be sensitive.

## Subscribe

Authenticate the connection independently. This example assumes a user owns rooms, each room has many messages, and `RoomAccess` implements the contract below. The complete running example is in `test/support/app.rb`; its random session mapping is for tests only.

```ruby
class MessagesChannel < ApplicationCable::Channel
  include Kyber::Rails::Channel

  private

  def subscribed
    id = params[:room_id].to_s
    return reject unless /\A[1-9][0-9]{0,18}\z/.match?(id) && id.to_i <= 9_223_372_036_854_775_807
    return reject if ApplicationRecord.with_connection(&:transaction_open?)

    ApplicationRecord.uncached do
      user = User.find(connection.current_user.id)
      room = user.rooms.find(id)
      stream_from_query room.messages.select(:id, :body, :created_at)
                            .order(created_at: :desc, id: :desc).limit(50),
                        policy: RoomAccess, context: {user_id: user.id, room_id: room.id}
    end
  rescue ActiveRecord::RecordNotFound
    reject
  end
end
```

Call once during subscription. Never accept SQL, policy, identity, filter structure, ordering or projection from the client. Only use an unloaded relation on one ordinary logged public table, without inheritance, partitions, RLS or rules. Require integer equality predicates joined by AND, explicit unique symbol columns including integer primary key `id`, simple selected-column ordering ending in `id`, and limit 1–50. Supported fields: int4, int8, text, varchar and timestamp with or without time zone. No joins, offsets, expressions, aliases or raw SQL. Unsupported shapes can be rejected locally or fail at Kyber. Drain before schema or policy changes.

### Active authorization is mandatory

* `RoomAccess.keys(user_id:, room_id:)` returns the lowercase SHA-256 hex digests of UTF-8 `user:<decimal id>` and `room:<decimal id>`. Use immutable scalar context with symbol keys, not model instances. Cover every dependency of the decision.
* `RoomAccess.ready?` must verify the installed signal function and enabled triggers, including arguments, event coverage and primary execution. `RoomAccess.call(user_id:, room_id:)` must reload the principal and check current room membership on the writing connection, uncached, outside a transaction. Only literal `true` grants. Use bounded statements and pool waits. Never depend on thread-local request state.
* Every writer must emit transactional `pg_notify('kyber_rails_acl_v1', key)` via AFTER triggers for old and new affected keys on insert/update/delete, including cascades. Send `*` on truncate. Match the Ruby encoding exactly. Include join tables, session revocation or other authorization inputs if applicable. Missing signals, disabled triggers and stale reads invalidate the guarantee. Do not use this model for time-based permissions without reliable invalidation.

Initial denial rejects before registration. After confirmation the reader LISTENs, checks again, and fences matching attempts when it processes invalidations. A fresh allow re-registers with a new baseline and continuous Cable revisions; denial or failed checks stop delivery. This is **not** a database-commit cutoff: propagation takes time and previously claimed or buffered frames cannot be recalled. No data handoff may be newly claimed under the old generation after the local fence.

## Consumer contract

Subscribe with `{channel: "MessagesChannel", room_id: "11", nonce: crypto.randomUUID()}`. The nonce distinguishes attempts and grants nothing. After confirmation, example message payloads for a two-row window are:

```json
{"type":"snapshot","rev":0,"rows":[{"id":"2","body":"B","created_at":null},{"id":"1","body":"A","created_at":null}]}
{"type":"delta","rev":1,"remove":["1"],"upsert":[{"id":"3","body":"C","created_at":null}],"order":["3","2"]}
```

Fields are PostgreSQL text or JSON null, not Rails-serialized objects. Check the exact projection (`id`, `body`, `created_at` here) on every row. Replace the view on revision zero, even when empty. For each consecutive delta, copy the ID map, delete known removals, set complete upserts, then render `order.map(id => next.get(id))` atomically. Require unique non-null string IDs, disjoint changes and exact map/order membership. Check the reconstructed view against the query limit (50 here), not just the upserts. A move can change only order. Removal means leaving the window, not necessarily deletion. An independent SQL insert can evict a row; deleting the new row can bring it back. Unchanged results consume no revision.

Ignore stale attempts. On reset (`{"type":"reset"}`), duplicate, gap, invalid patch or delta before snapshot, clear the view, unsubscribe and retry with a fresh nonce. Schedule at most two retries per incident (250 ms then 1 s); clear the budget on a healthy snapshot. On disconnect invalidate state and let Cable resubscribe. Stop on rejection, `{"type":"error","code":"unavailable"}`, exhausted budget or explicit stop; cancel pending retries. See `test/support/cable_client.rb` for the reducer and returned delays; the application schedules them.

## Operations and tests

Each active process shares one dedicated PG connection and I/O thread, two policy workers and two send workers, separate from Rails checkouts. Each watch still costs a Kyber subscription and local state. The admission ceiling is 64, not a throughput promise; the integration test exercises 12 simultaneous watches. Reads can wait 1 s. Operations and jobs have 5 s budgets. The first snapshot has 15 s from admission through handoff. Each invalidation requires a fresh verified whole within 15 s; repeated signals cannot extend a pending deadline. An unchanged rebase emits nothing.

Results and gem messages are limited to 1 MiB each. Use the default Rails JSON coder: the bound includes escaping and the entire identifier envelope. Keep identifiers short. Overflow stops only that watch; if even the generic error cannot fit, it is not sent. This does not limit Rails' own protocol messages. Partial publications have a 16 MiB/5 s budget. Uncooperative application callbacks can stall workers and shutdown. Shared reader loss affects all local watches; uncertain cleanup logs a fixed warning and may leave subscriptions until lease expiry (about 60 s in tests). Stop admission and call `Kyber::Rails::Registry.shutdown` before fork and during graceful shutdown. Start watches only in children. Normal exit also attempts cleanup.

From the source archive as a non-root user, put PG18 `initdb` and `pg_ctl` on PATH with the pinned extension installed. Use a short writable private TMPDIR for Unix sockets. Tests create a disposable socket-only database and loopback Puma listeners; allow time for the lost-session lease test.

```sh
bundle install
RAILS_ENV=test bundle exec rake test
RAILS_ENV=test bundle exec ruby -Ilib:test test/e2e_test.rb
bundle exec gem build kyber-rails.gemspec
```

MIT; see LICENSE.txt.
