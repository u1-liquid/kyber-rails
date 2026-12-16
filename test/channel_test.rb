require "test_helper"
require "support/app"

class ChannelTest < Minitest::Test
  Query = Kyber::Rails::Query
  Registry = Kyber::Rails::Registry

  class Connection
    attr_reader :subscriptions, :events, :current_user
    attr_accessor :open, :write, :options, :mode, :posted, :stream_ready

    def initialize(user)
      @current_user = user
      @subscriptions = ActionCable::Connection::Subscriptions.new(self)
      @events = []
      @open = true
      @write = -> { true }
    end

    def identifiers = [:current_user]
    def logger = Rails.logger
    def alive? = open
    def close = @events << :close
    def server = self
    def event_loop = self
    def pubsub = self
    def post(&block) = self.posted = block
    def subscribe(_name, _handler, ready) = self.stream_ready = ready
    def unsubscribe(_name, _handler) = events << :stream_stop

    def transmit(frame)
      case frame[:type]
      when "confirm_subscription" then events << :confirm
      when "reject_subscription" then events << :reject
      else
        events << frame
        write.call
      end
    end

    private

    def websocket = self
  end

  class ControlledChannel < ActionCable::Channel::Base
    include Kyber::Rails::Channel

    private

    def subscribed
      stream_from "ordinary" if connection.mode == :stream
      scope = Message.where(room_id: 11).select(:id).order(id: :desc).limit(10)
      stream_from_query(scope, **connection.options)
      stream_from_query(scope, **connection.options) if connection.mode == :twice
      stream_from_query(scope, stream: "public") if connection.mode == :mixed
      reject if connection.mode == :late_reject
    end

    def unsubscribed
      connection.events << :app_stop
    end
  end

  def setup
    App.boot!
    Database.reset!
    @connection = Connection.new(User.find(1))
    @connection.options = {policy: RoomAccess, context: {user_id: 1, room_id: 11}}
    @starts = []
    @events = @connection.events
    @start = lambda do |query, **args, &emit|
      @events << :start
      @starts << [query, args, emit]
      events = @events
      Object.new.tap { |handle| handle.define_singleton_method(:stop) { events << :stop } }
    end
  end

  def teardown
    @connection&.subscriptions&.unsubscribe_from_all
    ActiveRecord::Base.connection_handler.clear_active_connections!
  end

  def relation
    Room.find(11).messages.select(:id, :body, :created_at).order(created_at: :desc, id: :desc).limit(50)
  end

  def subscribe(id = "11", channel: MessagesChannel)
    @identifier = {channel: channel.name, room_id: id, nonce: SecureRandom.hex(4)}.to_json
    Registry.stub(:start, @start) { @connection.subscriptions.add("identifier" => @identifier) }
  end

  def test_authorized_relation
    assert RoomAccess.ready?, "trigger fixture not ready"
    assert RoomAccess.call(user_id: 1, room_id: 11)
    scope = relation
    query = Query.compile(scope)
    refute_nil query, "approved association must compile"
    assert_equal scope.to_sql, query.sql
    assert_same Message.connection_pool, query.pool
    assert_equal "kyber_reader", query.connection_parameters[:user]
    assert_equal Database.directory, query.connection_parameters[:host]
    assert query.frozen?
    refute_includes MessagesChannel.action_methods, "stream_from_query"
    subscribe
    assert_equal [:confirm, :start], @events
    compiled, options, = @starts.fetch(0)
    assert_equal query.sql, compiled.sql
    assert_equal({user_id: 1, room_id: 11}, options[:context])
    assert options[:context].frozen?
    assert options[:alive].call
    @connection.subscriptions.remove("identifier" => @identifier)
    assert_equal [:confirm, :start, :stop], @events
    refute options[:alive].call
  end

  def test_real_reader_revokes_without_a_message_write
    frames = Queue.new
    @connection.write = -> { frames << @events.last.fetch(:message); true }
    Database.writer.exec("INSERT INTO messages VALUES (91, 11, 'hello', '2026-12-16 10:00:00', 'hidden')")
    identifier = {channel: "MessagesChannel", room_id: "11", nonce: SecureRandom.hex(4)}.to_json
    @connection.subscriptions.add("identifier" => identifier)
    assert_equal :confirm, @events.first
    expected = ["91", "hello", "2026-12-16 10:00:00"]
    assert_equal({"type" => "snapshot", "stream" => "default", "rev" => 0, "rows" => [expected],
                  "cols" => [["id", 20], ["body", 25], ["created_at", 1114]]}, frames.pop(timeout: 18))
    assert_equal "1", Database.admin.exec("SELECT kyber.server()::jsonb->>'subscriptions'").getvalue(0, 0)
    Database.writer.exec("UPDATE rooms SET user_id=2 WHERE id=11")
    assert_equal({"type" => "error", "code" => "unavailable", "stream" => "default"}, frames.pop(timeout: 10))
    owner = Registry.current.instance_variable_get(:@readers).values.first.thread
    assert owner.join(10), "reader did not retire after denial"
    assert_empty frames
    assert_equal 0, Registry.size
    assert_equal "0", Database.admin.exec("SELECT kyber.server()::jsonb->>'subscriptions'").getvalue(0, 0)
  ensure
    Registry.shutdown
  end

  def test_revocation_leaves_identical_public_sibling_live
    @connection.mode = :mixed
    frames = Queue.new
    @connection.write = -> { frames << @events.last.fetch(:message); true }
    identifier = {channel: ControlledChannel.name, nonce: SecureRandom.hex(4)}.to_json
    @connection.subscriptions.add("identifier" => identifier)
    snapshots = 2.times.map { frames.pop(timeout: 10) }
    assert_equal %w[default public], snapshots.map { |frame| frame.fetch("stream") }.sort
    snapshots.each { |frame| assert_equal ["snapshot", 0, []], frame.values_at("type", "rev", "rows") }
    Database.writer.exec("UPDATE rooms SET user_id=2 WHERE id=11")
    assert_equal({"stream" => "default", "type" => "error", "code" => "unavailable"}, frames.pop(timeout: 10))
    Database.writer.exec("INSERT INTO messages VALUES (91, 11, 'hello', '2026-12-16 10:00:00', 'hidden')")
    assert_equal ["public", "delta", 1, [["a", 0, ["91"]]]], frames.pop(timeout: 10).values_at("stream", "type", "rev", "edits")
    @connection.subscriptions.remove("identifier" => identifier)
  ensure
    Registry.shutdown
    assert_equal [0, 0, 0], Database.counts
  end

  def test_second_start_failure_unwinds_first_handle
    @connection.mode = :mixed
    start = @start
    @start = -> (*args, **options, &emit) { start.call(*args, **options, &emit) if @starts.empty? }
    subscribe(channel: ControlledChannel)
    assert_equal [:confirm, :start, :stop], @events.first(3)
    assert_equal %w[default public].map { |stream| {"stream" => stream, "type" => "error", "code" => "unavailable"} },
      @events.drop(3).map { |frame| frame.fetch(:message) }
  end

  def test_deferred_stream_and_teardown
    @connection.mode = :stream
    subscribe(channel: ControlledChannel)
    assert_empty @events
    @connection.posted.call
    assert_empty @events
    Registry.stub(:start, @start) { @connection.stream_ready.call }
    assert_equal [:confirm, :start], @events
    @connection.subscriptions.remove("identifier" => @identifier)
    assert_equal [:confirm, :start, :stop, :app_stop, :stream_stop], @events
  end

  def test_early_unsubscribe_and_late_confirmation
    @connection.mode = :stream
    subscribe(channel: ControlledChannel)
    @connection.posted.call
    @connection.subscriptions.remove("identifier" => @identifier)
    Registry.stub(:start, @start) { @connection.stream_ready.call }
    assert_empty @starts
    assert_includes @events, :app_stop
  end

  def test_duplicate_and_late_reject
    [:twice, :late_reject].each do |mode|
      @connection.mode = mode
      subscribe(channel: ControlledChannel)
    end
    assert_equal [:app_stop, :reject] * 2, @events
    assert_empty @starts
  end

  def test_invalid_policy_inputs
    defaults = @connection.options
    invalid = [{policy: nil, context: nil}, {policy: nil}, {context: nil}, defaults.merge(extra: true),
               defaults.except(:context), defaults.except(:policy), defaults.merge(context: {user: @connection.current_user})]
    [[:keys, []], [:ready?, nil], [:call, "true"], [:call, false], [:call, :exception]].each do |name, value|
      policy = RoomAccess.clone
      policy.define_singleton_method(name) { |**| value == :exception ? raise : value }
      invalid << defaults.merge(policy: policy)
    end
    invalid.each do |options|
      @connection.options = options
      subscribe(channel: ControlledChannel)
    end
    assert_equal [:app_stop, :reject] * invalid.size, @events
    assert_empty @starts
  end

  def test_encoded_envelope_exact_limit_and_one_byte_over
    subscribe
    emit = @starts.first.last
    frame = {"type" => "snapshot", "rev" => 0, "rows" => [{"id" => "1", "body" => "<&>"}]}
    envelope = {identifier: @identifier, message: frame.merge("stream" => "default")}
    max = 1 << 20
    frame["rows"].first["body"] += "a" * (max - ActiveSupport::JSON.encode(envelope).bytesize)
    assert emit.call(frame)
    assert_equal max, ActiveSupport::JSON.encode(@events.pop).bytesize
    frame["rows"].first["body"] += "x"
    assert_operator ActiveSupport::JSON.encode(frame).bytesize, :<, max
    assert_equal :oversized, emit.call(frame)
    frame["rows"].first["body"] = "<" * 200_000
    assert_operator JSON.generate(envelope).bytesize, :<, max
    assert_operator ActiveSupport::JSON.encode(frame).bytesize, :>, max
    assert_equal :oversized, emit.call(frame)
    assert_equal [:confirm, :start], @events
  end

  def test_unrepresentable_error_does_not_write_or_close_shared_transport
    @identifier = JSON.generate(channel: "MessagesChannel", room_id: "11", nonce: "<" * 175_000)
    Registry.stub(:start, @start) { @connection.subscriptions.add("identifier" => @identifier) }
    emit = @starts.first.last
    refute emit.call(Kyber::Rails::Reader::ERROR)
    assert_equal [:confirm, :start], @events
  end

  def test_identifier_replacement_and_failed_write
    subscribe
    _, options, emit = @starts.first
    assert_equal :stale, emit.call({"type" => "snapshot"}) { false }
    assert_equal [:confirm, :start], @events
    map = @connection.subscriptions.__send__(:subscriptions)
    original = map.fetch(@identifier)
    map[@identifier] = MessagesChannel.new(@connection, @identifier)
    refute options[:alive].call
    refute emit.call({"type" => "reset"})
    assert_equal [:confirm, :start], @events
    map[@identifier] = original
    @connection.write = -> { false }
    assert_equal false, emit.call({"type" => "reset"})
    assert_equal :close, @events.last
  end

  def test_raising_transport_and_close_do_not_escape
    subscribe
    _, _, emit = @starts.first
    @connection.write = -> { raise IOError }
    @connection.define_singleton_method(:close) { events << :close; raise IOError }
    assert_equal false, emit.call({"type" => "reset"})
    assert_equal [:confirm, :start, {identifier: @identifier, message: {"type" => "reset", "stream" => "default"}}, :close], @events
  end

  def test_saturation
    @start = ->(*) { nil }
    subscribe
    assert_equal [:confirm, {identifier: @identifier, message: {"type" => "error", "code" => "unavailable", "stream" => "default"}}], @events
  end

  def test_access_lost_before_deferred_confirmation
    @connection.mode = :stream
    frames = Queue.new
    @connection.write = -> { frames << @events.last.fetch(:message); true }
    identifier = {channel: ControlledChannel.name, nonce: SecureRandom.hex(4)}.to_json
    @connection.subscriptions.add("identifier" => identifier)
    @connection.posted.call
    assert_empty @events
    Database.writer.exec("UPDATE rooms SET user_id=2 WHERE id=11")
    @connection.stream_ready.call
    assert_equal :confirm, @events.first
    assert_equal({"type" => "error", "code" => "unavailable", "stream" => "default"}, frames.pop(timeout: 10))
    assert Registry.current.instance_variable_get(:@readers).values.first.thread.join(10)
    assert_empty frames
    assert_equal 0, Registry.size
    assert_equal "0", Database.admin.exec("SELECT kyber.server()::jsonb->>'subscriptions'").getvalue(0, 0)
  ensure
    Registry.shutdown
  end

  def test_materialized_eager_load
    cached = User.eager_load(:rooms).order(id: :desc).limit(1)
    reads = []
    observer = -> (*args) { reads << args.last[:sql] if args.last[:sql].match?(/SELECT DISTINCT/i) }
    ActiveSupport::Notifications.subscribed(observer, "sql.active_record") do
      cached.to_sql
      refute_empty reads
      reads.clear
      scopes = [cached, User.eager_load(:rooms).limit(1), User.includes(:rooms).references(:rooms).offset(1),
                Room.eager_load(:user).joins(:messages).limit(1)]
      scopes.each { |scope| assert_raises(Kyber::Rails::InvalidQuery) { Query.compile(scope) } }
      assert_empty reads
      [User.joins(:rooms).limit(1).load, Room.eager_load(:user).limit(1), User.eager_load(:rooms)].each do |scope|
        assert_equal scope.to_sql, Query.compile(scope).sql
      end
      assert_empty reads
    end
  end

  def test_invalid_role_never_registers
    [false, true, :kyber_reader, "", "kyber_reader\0", 1].each do |role|
      @connection.options = {role: role}
      subscribe(channel: ControlledChannel)
      assert_empty @starts
      assert_equal :reject, @events.last
      assert_raises(Kyber::Rails::InvalidQuery) { Kyber.subscribe(relation, role: role) {} }
    end
  ensure
    Registry.shutdown
  end

  def test_query_rejects_changed_session_and_preserves_all_predicates
    scope = relation.where(id: 91)
    assert_equal scope.to_sql, Query.compile(scope).sql
    ApplicationRecord.with_connection do |db|
      db.execute("SET search_path = pg_catalog, public")
      assert_raises(Kyber::Rails::InvalidQuery) { Query.compile(scope) }
    ensure
      db.execute("SET search_path = public")
    end
    ApplicationRecord.transaction do
      assert_raises(Kyber::Rails::InvalidQuery) { Query.compile(scope) }
      refute RoomAccess.ready?
    end
    refute ApplicationRecord.connection_pool.active_connection?
  end

  def test_initial_policy_rejection
    Database.admin.exec("ALTER TABLE rooms DISABLE TRIGGER acl_row")
    refute RoomAccess.ready?
    subscribe
    assert_equal [:reject], @events
    assert_empty @starts
  ensure
    Database.admin.exec("ALTER TABLE rooms ENABLE TRIGGER acl_row")
  end

  def test_rejection
    scope = relation
    assert_raises(Kyber::Rails::InvalidQuery) { Query.compile(scope.to_sql) }
    [scope.offset(0), scope.limit(0), scope.limit(51), scope.limit(nil), scope.lock,
     scope.joins(:room), scope.includes(:room), scope.distinct, scope.reselect(:body), scope.reselect(:id, :id),
     scope.reselect("*"), scope.reselect("id AS body"), scope.reselect(:id, :body), scope.reorder(:created_at),
     scope.reorder("id DESC"), scope.where("id > 1"), scope.where(body: "text"), scope.where(id: [1, 2]),
     scope.unscope(:where), scope.group(:id), scope.from("messages"), relation.load].each do |candidate|
      assert_equal candidate.to_sql, Query.compile(candidate).sql
    end
    [nil, "22", [11], "01", "9223372036854775808"].each { |id| subscribe(id) }
    ApplicationRecord.transaction { subscribe }
    assert_equal [:reject] * 6, @events
    assert_empty @starts
  end

  def test_stale_authorization
    shared = @connection.current_user
    shared.rooms.load
    sql = []
    listener = ->(*args) { sql << args.last if args.last[:sql].include?('FROM "rooms"') }
    ActiveSupport::Notifications.subscribed(listener, "sql.active_record") do
      ApplicationRecord.cache do
        User.find(1).rooms.find(11)
        Database.writer.exec("UPDATE rooms SET user_id = 2 WHERE id = 11")
        assert_equal 11, shared.rooms.find(11).id
        assert_equal 11, User.find(1).rooms.find(11).id
        assert sql.last[:cached]
        sql.clear
        subscribe
        assert_equal [:reject], @events
        assert sql.any? { |event| !event[:cached] && event[:sql].include?('"user_id"') }
        sql.clear
        refute RoomAccess.call(user_id: 1, room_id: 11)
        assert sql.any? { |event| !event[:cached] }
        assert shared.rooms.loaded?
        assert_empty @starts
      end
    end
  end

  def test_trigger_keys_and_restricted_roles
    PG.connect(Database.params("kyber_reader")) do |pg|
      pg.exec("LISTEN kyber_rails_acl_v1")
      assert_raises(PG::InsufficientPrivilege) { pg.exec("SELECT secret FROM messages") }
      assert_raises(PG::InsufficientPrivilege) { Database.writer.exec("ALTER TABLE rooms DISABLE TRIGGER acl_row") }
      Database.writer.exec("UPDATE rooms SET id = 12 WHERE id = 11")
      keys = 2.times.map { pg.wait_for_notify(2) { |_, _, key| break key } }
      assert_equal [11, 12].map { |id| RoomAccess.keys(user_id: 1, room_id: id).last }, keys
      Database.writer.exec("TRUNCATE users, rooms, messages")
      assert_equal "*", pg.wait_for_notify(2) { |_, _, key| break key }
    end
  end
end
