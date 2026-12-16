# kyber-rails

Subscribe to PostgreSQL query results from Ruby, Active Record or Action Cable. Kyber produces the initial snapshot and subsequent committed states. Writes made outside Rails work too. This is a live view, **not a commit log**: intermediate states may coalesce. There is no separate Rails snapshot query, polling of the relation or model broadcast.

## Install

For a published version, follow [GitHub's RubyGems registry instructions](https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-rubygems-registry). Packages start private. You need package access and a personal access token (classic) with `read:packages`. Supply `USERNAME:TOKEN` through `BUNDLE_RUBYGEMS__PKG__GITHUB__COM` in your secret manager, not in the Gemfile. Keep your normal default source and scope only this gem to GitHub Packages.

Standalone Ruby needs pg and json, not Rails:

```ruby
source "https://rubygems.pkg.github.com/u1-liquid" do
  gem "kyber-rails", "0.1.0", require: "kyber"
end
```

For Rails, include Rails 8.1.1 in the application and use this block instead:

```ruby
source "https://rubygems.pkg.github.com/u1-liquid" do
  gem "kyber-rails", "0.1.0", require: "kyber-rails"
end
```

Run `bundle install`. Before publication, use `path: "../kyber-rails"` instead of the source block and version. The [chat example](example/README.md) pins actioncable, activerecord and railties separately. The local reference environment is Ruby 4.0.9, pg 1.6.3, json 2.21.2 and PostgreSQL 18.7 on Linux. The adapter depends on Rails internals.

Install Kyber built for your PostgreSQL server. We tested [Kyber v0.1.1](https://github.com/reylosql/kyber/tree/9d96e6d2ef909a47b82af513620fa5b323dd2905). The gem uses the SQL functions and validates their responses rather than checking a version string. Other builds are untested. Enable `wal_level=logical`, provision workers and replication slots, bound and monitor retained WAL and have the administrator run `CREATE EXTENSION kyber` in each database.

Use a direct, writable primary with UTF8, UTC and ISO, MDY. Configure one explicit host, port (default 5432), database and login per connection. No transaction pooler, host list or service indirection. Restrict schema creation and function execution. Grant a non-owner login without superuser or BYPASSRLS only the required SELECT, schema USAGE and EXECUTE on `kyber.subscribe`, `kyber.next` and `kyber.unsubscribe`. See `test/support/database.rb` for grants and triggers. The gem installs neither. Protect logs; SQL, identifiers and errors can contain sensitive data.

## Ruby

```ruby
require "kyber"
client = Kyber::Client.new(connection: {host: "/run/postgresql", dbname: "games", user: "viewer"})
events = Queue.new
sql = <<~SQL
  SELECT player, sum(points)::int AS total FROM scores
  WHERE points >= $1::int GROUP BY player ORDER BY total DESC, player LIMIT 2
SQL
watch = client.subscribe(sql, params: ["0"], settings: {"search_path" => "public"}) { |event| events << event }
begin
  p events.pop(timeout: 20)
ensure
  watch.stop
  client.close
end
```

The block runs asynchronously; keep it short and thread-safe. Stop a handle repeatedly if needed. `close` stops that client's watches and prevents new ones. Use numbered parameters and flat text values (`nil` binds SQL NULL), not interpolation. `role:` names a role the login may SET ROLE to; it is bound to the subscription, not switched on the reader connection. Configure an explicit accessible search path of simple lowercase schema names. The adapter rejects missing schemas rather than silently resolving to another table. Set it explicitly if your login has PostgreSQL's default `"$user", public` path. Startup `-c name=value` and `--name=value` settings are forwarded before explicit overrides. Use string values; role, session authorization, encodings, worker and other reserved settings are not override channels.

## Active Record and Cable

```ruby
require "kyber-rails"
scope = Score.select("player, sum(points)::int AS total").group(:player).order("total DESC, player").limit(2)
watch = Kyber.subscribe(scope) { |event| p event }
# Later, on teardown:
watch.stop
```

The relation's SQL, including all predicates, is compiled in its writing pool, even when loaded. No ID, ORDER BY or LIMIT is injected. Use deterministic ordering when order matters. Kyber decides SQL eligibility. Join, aggregate, CTE and window queries can be live. A volatile clock such as `now()`, writes and temporary or foreign tables can be refused. Server memory and result limits still apply.

Rails can execute a separate ID lookup when eager loading a collection with LIMIT or OFFSET, even during `to_sql`. Such relations are rejected before compilation, including cached SQL. Use a single-statement join with an explicit projection instead. Ordinary limited joins and loaded single-statement relations are supported.

Subscribe outside transactions. Configure `schema_search_path` explicitly. Use a dedicated pool per stable identity; arbitrary request session state is not inherited. Pass tenant settings such as `settings: {"app.tenant" => "east"}` explicitly and configure matching connection variables. The adapter compares declared settings and role against the actual caller; it cannot detect arbitrary undeclared `SET` commands. Do not depend on undeclared custom GUCs, temporary objects, role changes or session-local overrides. Fail closed in database policies if tenant context is missing. Drain watches before schema, grants or policy changes.

```ruby
class MessagesChannel < ApplicationCable::Channel
  include Kyber::Rails::Channel

  private

  def subscribed
    user = connection.current_user
    room = user.rooms.find(params.fetch(:room_id))
    stream_from_query room.messages.select(:id, :body, :created_at)
                          .order(created_at: :desc, id: :desc).limit(50),
                      stream: "messages", policy: RoomAccess,
                      context: {user_id: user.id, room_id: room.id}
  rescue ActiveRecord::RecordNotFound, KeyError
    reject
  end
end
```

Authenticate the connection independently. Declare streams during subscription with distinct server-chosen names (default `default`). They start after confirmation. **Omitting both authorization options makes a stream public.** Use that only for intentionally public results. Explicit nil, missing halves or unknown options reject setup. Never accept SQL, settings, role, policy, principal, ordering or projection from the browser. Scope data from trusted server-side associations.

For protected streams:

* `RoomAccess.keys(user_id:, room_id:)` returns a nonempty array of lowercase SHA-256 hex digests, e.g. of UTF-8 `user:<decimal id>` and `room:<decimal id>`. Cover every authorization dependency. Pass immutable scalar context with symbol keys, not models.
* `ready?` checks signal functions and enabled triggers, arguments, event coverage and primary execution. `call(**context)` reloads the principal and current membership uncached on the captured writing scope. Both must query through models using the subscribed model's pool: selecting a role and shard does not redirect unrelated `ActiveRecord::Base` models. Only literal `true` from both grants access. Bound statements and pool waits. Do not depend on request thread state.
* Every writer needs transactional AFTER triggers calling `pg_notify('kyber_rails_acl_v1', key)` for old and new affected keys on insert/update/delete including cascades, and `*` on truncate. Include join tables and session revocation when applicable. Missing signals, stale reads or disabled triggers invalidate the guarantee. Time-based expiry needs its own reliable invalidation.

Initial denial rejects. After LISTEN commits, authorization runs again before registration. A matching signal fences pending data, retires the registration and requires fresh permission and a verified whole. Denial ends the watch. This is not a database-commit cutoff: propagation takes time and claimed frames cannot be recalled. Connection loss requires fresh checks. No authorization query runs for each ordinary data change.

## Migration from ID maps

Upgrade server and consumers together. Replace `remove`, `upsert` and `order` maps with ordered column descriptors and positional rows. Key state by subscription attempt **and** stream. Subscribe with a fresh nonce, e.g. `{channel: "MessagesChannel", room_id: "11", nonce: crypto.randomUUID()}`. It distinguishes attempts, not permissions.

```json
{"stream":"messages","type":"snapshot","rev":0,"cols":[["id",20],["body",25],["created_at",1114]],"rows":[["2","B",null],["1","A",null]]}
{"stream":"messages","type":"delta","rev":1,"edits":[["r",1],["a",0,["3","C",null]]]}
```

1. Ignore stale identifiers. Expect revision zero first, then consecutive revisions per stream. A snapshot at any expected revision replaces columns and rows, even when empty. Validate the application's projection and row widths. Duplicate labels and rows are significant.
2. Apply edits to a copy in sequence, then publish atomically. Zero-based `r` removes at the index, `a` inserts a complete row at the index, `m` removes at the first index then inserts at the second. Reject invalid bounds. A removal need not mean deletion. A skipped base can produce a replacement snapshot; unchanged results consume no revision.
3. Cable cells are PostgreSQL text or null. Ruby events omit `stream`, decode common numeric, boolean, date and timestamp OIDs after digest verification, and preserve unknown text with its OID. Ruby failures can carry `code` and `error`; Cable redacts details.
4. On `reset`, gaps, duplicates or invalid patches clear state, unsubscribe and retry with a fresh nonce (250 ms, then 1 s; reset budget on a healthy snapshot). An emitted reset ends the server attempt. On disconnect discard the old view. Stop on rejection, terminal `error`, exhausted retries or explicit stop. Cancel timers. See `test/support/cable_client.rb` and `example/public/window.js`.

## Operations and tests

The Ruby core shares one dedicated PG session and one I/O thread per compatible target group. Two workers check access and two deliver updates. Each watch has its own registration, result and delivery state. While a send is in progress, newer results replace the pending result. The Rails adapter compiles relations, runs checks in the owning pool and transmits through Action Cable.

Client `limits:` accepts positive `publication_bytes` (16 MiB of unfinished records awaiting continuation), `publication_timeout` (5 seconds to assemble a publication), `operation_timeout` (5 seconds) and `first_timeout` (15 seconds for initial delivery or rebase). Size queries and subscription counts for the memory and transport capacity of your application.

Stop admission and call `Kyber::Rails::Registry.shutdown` before fork and graceful exit. Start watches only in children. Uncooperative callbacks can stall shutdown. Uncertain cleanup emits a redacted warning.

If the outcome of registration or removal is unknown after connection loss, the reader abandons that channel rather than renewing possible orphans. Active siblings receive a terminal reset; retry on a new attempt with fresh authorization. The abandoned registrations can remain visible until lease expiry.

Run as a non-root user with the pinned extension installed, PG18 binaries on PATH and a short private TMPDIR. The suite creates disposable socket-only clusters and loopback listeners. Allow time for real lease expiry.

From the repository root, run the same checks as CI. The test job runs RuboCop with the Rails Omakase rules before the tests.

```sh
bundle install
bundle exec rubocop
RAILS_ENV=test bundle exec rake test
bundle exec gem build kyber-rails.gemspec
```

Check the built gem outside Bundler with two clean gem homes. Install the gem and its runtime dependencies in the first, then run `ruby test/support/installed.rb core`. In the second, install the gem and Rails with Active Record and Action Cable, then run `ruby test/support/installed.rb rails`. Set `GEM_HOME` and `GEM_PATH` for each run; do not add the checkout to the load path.

## Release and recovery

CI never publishes. After the push CI for the intended `main` commit succeeds, an authorized maintainer can run **Publish gem** on `u1-liquid/kyber-rails` from `main`. Enter the exact gemspec `expected_version` (currently `0.1.0`), explicitly choose `publish` and leave `original_sha256` blank. Only the publish job has package write permission. It uses the workflow `GITHUB_TOKEN` and an explicit `--host https://rubygems.pkg.github.com/u1-liquid`. Save the commit, version and SHA256 printed before upload.

If upload or verification fails, do not rerun publication. Check the original run log and package access. Dispatch a new run in the default `verify` mode with the same version and the original lowercase `original_sha256`, not a rebuild's hash. Use a `main` revision with that gemspec version. Verification reads the registry, checks the downloaded bytes against the original digest and loads the installed gem outside Bundler. Check the reported link and visibility; the workflow does not change access. If the digest is missing, the version is absent or the bytes differ, stop and reconcile with the package owner before considering another release.

MIT; see LICENSE.txt. Test vectors in `test/conformance` retain their upstream license.
