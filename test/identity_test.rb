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
    [EastItem, WestItem].zip(%w[east west]).each do |model, schema|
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
        schema_search_path: schema, variables: {"app.tenant" => "a"}))
    end
  end

  def teardown
    Kyber::Rails::Registry.shutdown
    assert_equal [0, 0, 0], Database.counts
    [EastItem, WestItem].each(&:remove_connection)
    @admin.exec("DROP SCHEMA east, west CASCADE; DROP ROLE viewer")
  end

  def test_pools
    queues = [EastItem, WestItem].map do |model|
      events = Queue.new
      Kyber.subscribe(model.select(:label), settings: {"app.tenant" => "a"}) { |frame| events << frame }
      events
    end
    queues.zip(%w[east west]).each do |queue, schema|
      assert_equal [[schema]], queue.pop(timeout: 6).fetch("rows")
    end
    @admin.exec("UPDATE east.items SET label=label||'!' ; UPDATE west.items SET label=label||'!'")
    queues.zip(%w[east west]).each do |queue, schema|
      frame = queue.pop(timeout: 6)
      assert_equal [[schema + "!"]], frame["rows"] || frame.fetch("edits").filter_map { |op, _, row| row if op == "a" }
    end
  end

  def test_conflicts
    assert_raises(Kyber::Rails::InvalidQuery) { Kyber.subscribe(EastItem.all) {} }
    assert_raises(Kyber::Rails::InvalidQuery) { Kyber.subscribe(EastItem.all, settings: {"app.tenant" => "b"}) {} }
    client = Kyber::Client.new(connection: @params)
    %w[role session_authorization client_encoding kyber.worker].each do |name|
      assert_raises(ArgumentError) { client.subscribe("SELECT 1", settings: {name => "invalid"}) {} }
    end
    events = Queue.new
    client.subscribe("SELECT label FROM items", settings: {"search_path" => "missing, east", "app.tenant" => "a"}) { |e| events << e }
    assert_equal "error", events.pop(timeout: 6).fetch("type")
  end

  def test_role
    client = Kyber::Client.new(connection: @params)
    events = Queue.new
    settings = {"search_path" => "west", "app.tenant" => "b"}
    client.subscribe("SELECT label FROM items", settings: settings, role: "viewer") { |e| events << e }
    assert_equal [["canary"]], events.pop(timeout: 6).fetch("rows")
    client.subscribe("SELECT label FROM items", settings: settings, role: "postgres") { |e| events << e }
    assert_equal "error", events.pop(timeout: 6).fetch("type")
  end
end
