require "test_helper"
require "support/app"

class EastItem < ActiveRecord::Base
  self.table_name = "items"
end

class WestItem < ActiveRecord::Base
  self.table_name = "items"
end

class IdentityTest < Minitest::Test
  def setup
    App.boot!
    @admin = Database.admin
    @params = Database.params("kyber_reader")
    @admin.exec("CREATE ROLE viewer NOBYPASSRLS; GRANT viewer TO kyber_reader")
    [ EastItem, WestItem ].zip(%w[east west]).each do |model, schema|
      @admin.exec(<<~SQL)
        CREATE SCHEMA #{schema};
        CREATE TABLE #{schema}.items(tenant text, label text);
        INSERT INTO #{schema}.items VALUES ('a','#{schema}'), ('b','canary');
        ALTER TABLE #{schema}.items ENABLE ROW LEVEL SECURITY;
        CREATE POLICY scoped ON #{schema}.items TO viewer USING (tenant=current_setting('app.tenant'));
        GRANT USAGE ON SCHEMA #{schema} TO viewer;
        GRANT SELECT ON #{schema}.items TO viewer;
      SQL
      model.establish_connection(ActiveRecord::Base.connection_db_config.configuration_hash.merge(
        schema_search_path: schema, variables: { "app.tenant" => "a" }))
    end
  end

  def teardown
    Kyber::Rails::Registry.shutdown
    assert_equal [ 0, 0, 0 ], Database.counts
  ensure
    [ EastItem, WestItem ].each(&:remove_connection)
    @admin.exec("DROP SCHEMA IF EXISTS east, west CASCADE; DROP ROLE IF EXISTS viewer")
  end

  def test_pools
    queues = [ EastItem, WestItem ].map do |model|
      events = Queue.new
      Kyber.subscribe(model.select(:label), settings: { "app.tenant" => "a" }) { |frame| events << frame }
      events
    end
    queues.zip(%w[east west]).each do |queue, schema|
      assert_equal [ [ schema ] ], queue.pop(timeout: 6).fetch("rows")
    end
    @admin.exec("UPDATE east.items SET label=label||'!' ; UPDATE west.items SET label=label||'!'")
    queues.zip(%w[east west]).each do |queue, schema|
      frame = queue.pop(timeout: 6)
      assert_equal [ [ schema + "!" ] ], frame["rows"] || frame.fetch("edits").filter_map { |op, _, row| row if op == "a" }
    end
  end

  def test_protected_policy_reads_captured_pool_on_recheck
    checks, frames = Queue.new, Queue.new
    policy = Object.new
    policy.define_singleton_method(:ready?) { true }
    policy.define_singleton_method(:call) do |expected:|
      labels = EastItem.pluck(:label)
      checks << labels
      labels == [ expected ]
    end
    @admin.exec("UPDATE west.items SET label='west-canary' WHERE tenant='a'")
    assert_equal [ "west-canary" ], WestItem.pluck(:label)
    refute_same ActiveRecord::Base.connection_pool, EastItem.connection_pool
    query = Kyber::Rails::Query.compile(EastItem.select(:tenant), settings: { "app.tenant" => "a" })
    context = { expected: "east".freeze }.freeze
    assert query.executor.call(true) { policy.call(**context) }
    key = Digest::SHA256.hexdigest("east-access")
    handle = Kyber::Rails::Registry.start(query, policy: policy, keys: [ key ], context: context, alive: -> { true }) do |frame, &claim|
      frames << frame if claim.call
    end
    assert_equal [ [ "a" ] ], frames.pop(timeout: 10).fetch("rows")
    2.times { assert_equal [ "east" ], checks.pop(timeout: 2) }
    @admin.exec("BEGIN; UPDATE east.items SET label='revoked' WHERE tenant='a'; NOTIFY kyber_rails_acl_v1, '#{key}'; COMMIT")
    assert_equal [ "revoked" ], checks.pop(timeout: 10)
    assert_equal "error", frames.pop(timeout: 10).fetch("type")
    assert_empty frames
  ensure
    handle&.stop
  end

  def test_database_isolation
    @admin.exec("CREATE DATABASE other_kyber")
    PG.connect(**Database.params("postgres"), dbname: "other_kyber") do |other|
      other.exec(<<~SQL)
        CREATE EXTENSION kyber;
        CREATE SCHEMA east;
        CREATE TABLE east.items(label text);
        INSERT INTO east.items VALUES ('other');
        GRANT USAGE ON SCHEMA east TO kyber_reader;
        GRANT SELECT ON east.items TO kyber_reader;
        GRANT EXECUTE ON FUNCTION kyber.subscribe(bigint,text,text[],text[],regrole),
          kyber.next(bigint,bigint,integer,bigint,pg_lsn,bigint), kyber.unsubscribe(bigint) TO kyber_reader;
      SQL
      clients = [ @params, @params.merge(dbname: "other_kyber") ].map { |params| Kyber::Client.new(connection: params) }
      queues = clients.map do |client|
        events = Queue.new
        client.subscribe("SELECT label FROM items", settings: { "search_path" => "east", "app.tenant" => "a" }) { |event| events << event }
        events
      end
      assert_equal [ [ "east" ] ], queues.first.pop(timeout: 10).fetch("rows")
      assert_equal [ [ "other" ] ], queues.last.pop(timeout: 10).fetch("rows")
      other.exec("UPDATE east.items SET label='changed'")
      assert_equal [ "a", 0, [ "changed" ] ], queues.last.pop(timeout: 10).fetch("edits").last
      @admin.exec("UPDATE east.items SET label='local' WHERE tenant='a'")
      assert_equal [ "a", 0, [ "local" ] ], queues.first.pop(timeout: 10).fetch("edits").last
      clients.each(&:close)
      Kyber::Rails::Registry.shutdown
      assert_equal [ 0, 0, 0 ], Database.counts(other)
    ensure
      Kyber::Rails::Registry.shutdown
      # The cluster harness owns the database and its active logical slot.
      other.exec("DROP SCHEMA IF EXISTS east CASCADE")
    end
  end

  def test_conflicts
    [ "-c role=viewer", "-c kyber.worker=on", "-x", "endpoint=unknown" ].each do |options|
      assert_raises(ArgumentError) { Kyber::Client.new(connection: @params.merge(options: options)) }
    end
    assert_raises(Kyber::Rails::InvalidQuery) { Kyber.subscribe(EastItem.all) { } }
    assert_raises(Kyber::Rails::InvalidQuery) { Kyber.subscribe(EastItem.all, settings: { "app.tenant" => "b" }) { } }
    client = Kyber::Client.new(connection: @params)
    %w[role session_authorization client_encoding kyber.worker].each do |name|
      assert_raises(ArgumentError) { client.subscribe("SELECT 1", settings: { name => "invalid" }) { } }
    end
    events = Queue.new
    client.subscribe("SELECT label FROM items", settings: { "search_path" => "missing, east", "app.tenant" => "a" }) { |e| events << e }
    assert_equal "error", events.pop(timeout: 6).fetch("type")
  end

  def test_role
    client = Kyber::Client.new(connection: @params)
    events = Queue.new
    settings = { "search_path" => "west", "app.tenant" => "b" }
    client.subscribe("SELECT label FROM items", settings: settings, role: "viewer") { |e| events << e }
    assert_equal [ [ "canary" ] ], events.pop(timeout: 6).fetch("rows")
    client.subscribe("SELECT label FROM items", settings: settings, role: "postgres") { |e| events << e }
    assert_equal "error", events.pop(timeout: 6).fetch("type")
  end
end
