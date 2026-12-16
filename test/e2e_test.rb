require "test_helper"
require "support/app"
require "support/cable_client"
require "puma"

module CableProbe
  class << self
    attr_accessor :events, :retired, :samples, :pause, :observer, :reads, :failure, :bodies, :loss, :ids
  end

  module Dispatch
    def send_query_params(sql, params, ...)
      if CableProbe.ids
        @registration = sql == Kyber::Core::Reader::SUBSCRIBE
        if sql == Kyber::Core::Reader::UNSUBSCRIBE && CableProbe.loss == :before_stop
          CableProbe.loss = nil
          raise PG::UnableToSend
        end
      end
      result = super
      if CableProbe.events
        case sql
        when "LISTEN kyber_rails_acl_v1" then CableProbe.events << [ :listen ]
        when Kyber::Core::Reader::NEXT_PAGE then CableProbe.events << [ :read ]
        when Kyber::Core::Reader::SUBSCRIBE then CableProbe.events << [ :subscribe, params.first ]
        when Kyber::Core::Reader::UNSUBSCRIBE then CableProbe.events << [ :unsubscribe, params.first ]
        end
      end
      result
    end
  end

  module LostReply
    def get_result
      result = super
      if CableProbe.ids && @registration && result
        CableProbe.ids << result.getvalue(0, 0)
        if CableProbe.loss == :after_start
          CableProbe.loss = nil
          result.clear
          raise PG::ConnectionBad
        end
      end
      result
    end
  end

  module Reader
    private

    def consume(page)
      page.each { |row| CableProbe.bodies&.push(JSON.parse(row.fetch("body"))) if row["sub"].to_i.positive? }
      page.each { |row| CableProbe.events&.push([ :packed ]) if row["sub"] == "-2" }
      super
      CableProbe.reads&.push([ @registered.keys, page.empty? ])
    end

    def command(sql, ...)
      result = super
      if CableProbe.samples && [ Kyber::Core::Reader::SUBSCRIBE, Kyber::Core::Reader::UNSUBSCRIBE ].include?(sql)
        CableProbe.samples << [ *Database.counts(CableProbe.observer), Thread.current.object_id, *@workers.select(&:alive?).map(&:object_id) ]
      end
      result
    end

    def forget(attempt)
      super
      CableProbe.retired&.push(true)
    end
  end

  module Admission
    def start(...)
      CableProbe.events&.push([ :start ])
      super
    end
  end

  module Transport
    private def handle_close
      super
    rescue RaisingChannel::Failure => error
      CableProbe.failure << [ self, error ]
      raise
    end

    def transmit(frame)
      CableProbe.events&.push([ :write, frame[:message]["type"] ]) if frame[:identifier] && frame[:message].is_a?(Hash)
      super
    end
  end

  module Policy
    def call(...)
      CableProbe.events&.push([ :policy ])
      result = super
      if (pause = CableProbe.pause) && result
        CableProbe.pause = nil
        pause.first << true
        raise "admission barrier expired" unless pause.last.pop(timeout: 8)
      end
      result
    end
  end
end

class RaisingChannel < ActionCable::Channel::Base
  class Failure < StandardError; end

  def unsubscribed
    raise Failure, "fixture sibling teardown"
  end
end

MessagesChannel.before_unsubscribe { CableProbe.events&.push([ :callback ]) }
PG::Connection.prepend(CableProbe::Dispatch)
PG::Connection.prepend(CableProbe::LostReply)
Kyber::Core::Reader.prepend(CableProbe::Reader)
Kyber::Rails::Registry.prepend(CableProbe::Admission)
RoomAccess.singleton_class.prepend(CableProbe::Policy)
CableConnection.prepend(CableProbe::Transport)

class E2ETest < Minitest::Test
  include DigestFixture
  Registry = Kyber::Rails::Registry

  def setup
    @clients = []
    App.boot!
    counts(0)
    Database.reset!
    assert_equal [ [ "r", "f", "f" ] ], Database.admin.exec(<<~SQL).values
      SELECT relkind, relrowsecurity, relhasrules FROM pg_class WHERE oid='public.messages'::regclass
    SQL
    CableProbe.events = []
    CableProbe.retired = Queue.new
    CableProbe.reads = Queue.new
    CableProbe.failure = Queue.new
    @notifications = ActiveSupport::Notifications.subscribe(/\A(sql.active_record|broadcast.action_cable)\z/) do |name, *_, payload|
      if name == "broadcast.action_cable"
        CableProbe.events << [ :broadcast ]
      elsif payload[:sql].match?(/FROM "(?:rooms|users)"|FROM pg_trigger/)
        CableProbe.events << [ :sql, payload[:cached] ]
      end
    end
    @writer = Database.writer
    @writer.exec(<<~SQL)
      INSERT INTO messages SELECT i,11,'A'||i,'2026-12-16 10:00:00','secret' FROM generate_series(1,50) i;
      INSERT INTO messages VALUES (101,22,'sentinel','2026-12-16 10:00:00','secret');
    SQL
    @server = Puma::Server.new(App.instance)
    @server.add_tcp_listener("127.0.0.1", 0)
    @port = @server.connected_ports.first
    @puma = @server.run
  end

  def teardown
    @release&.push(true)
    @clients.each(&:close)
    stop_peer if @peer
    reader = Registry.current.instance_variable_get(:@readers).values.first
    assert reader.thread.join(10) if reader
    counts(0)
  ensure
    @server&.stop(true)
    ActionCable.server.restart
    Registry.shutdown
    CableProbe.observer&.finish
    CableProbe.observer = CableProbe.reads = CableProbe.failure = nil
    CableProbe.bodies = nil
    ActiveSupport::Notifications.unsubscribe(@notifications) if @notifications
    CableProbe.events = CableProbe.retired = CableProbe.samples = CableProbe.pause = nil
    refute @puma&.alive?
  end

  def test_child_boot_and_exit_with_live_watch
    assert system(RbConfig.ruby, "-Ilib:test", File.expand_path("support/app.rb", __dir__), Database.directory, "fork")
    counts(0)
  end

  def test_consumer_terminal_error
    client = watch(connect, 11)
    assert_nil client.consume("identifier" => client.identifier, "message" => { "type" => "error", "code" => "unavailable" })
    assert_nil client.rows
    assert_nil client.identifier
    assert_nil client.retry_subscription
    retire(1, 0)
  end

  def test_external_commits
    CableProbe.bodies = []
    client = connect
    watch(client, 11)
    snapshot = CableProbe.bodies.find { |b| b.key?("rows") }
    expected = Database.expected_rows(11).map { |r| r.values_at("id", "body", "created_at") }
    assert_equal expected, snapshot.fetch("rows")
    assert_equal fixture_digest(expected), snapshot.fetch("digest")
    assert_equal (1..50).to_a.reverse.map(&:to_s), client.rows.pluck("id")
    assert_equal %w[body created_at id], client.rows.first.keys.sort
    counts(1)
    denied = connect(2)
    denied.subscribe(room_id: 11)
    rejection = denied.receive(now + 10)
    assert_equal({ "identifier" => denied.identifier, "type" => "reject_subscription" }, rejection)
    assert_nil denied.consume(rejection)
    assert_nil denied.identifier
    assert_nil denied.retry_subscription
    assert_equal [ 1, 1 ], admissions
    before = authorization
    @writer.exec(<<~SQL)
      BEGIN; INSERT INTO messages VALUES (52,11,'rollback','2026-12-16 10:00:00'); ROLLBACK;
      UPDATE messages SET body='sentinel!' WHERE id=101;
      UPDATE messages SET secret='hidden' WHERE id=50;
    SQL
    insert = change(client, 1, "INSERT INTO messages(id,room_id,body,created_at) VALUES(51,$1,'C','2026-12-16 10:00:00')")
    assert_includes insert.fetch("edits"), [ "r", 49 ]
    assert_equal [ "51" ], insert.fetch("edits").filter_map { |op, _, row| row.first if op == "a" }
    edit = change(client, 2, "UPDATE messages SET body='B!' WHERE room_id=$1 AND id=50")
    assert_equal [ "50" ], edit.fetch("edits").filter_map { |op, _, row| row.first if op == "a" }
    deletion = change(client, 3, "DELETE FROM messages WHERE room_id=$1 AND id=51")
    assert_includes deletion.fetch("edits"), [ "r", 0 ]
    assert_equal [ "1" ], deletion.fetch("edits").filter_map { |op, _, row| row.first if op == "a" }
    change(client, 4, "UPDATE messages SET created_at='2026-12-16 11:00:00' WHERE room_id=$1 AND id=1")
    assert_equal "1", client.rows.first.fetch("id")
    assert_nil denied.receive(now)
    assert_equal before, authorization
    assert_equal 0, Message.writes
    assert_equal 0, total(:broadcast)
    assert_equal 5, total(:write)
    warn "message commits: policy/SQL delta=0/0 callbacks=0 broadcasts=0"
  end

  def test_same_socket_revocation
    client = watch(connect, 11)
    client.unsubscribe
    retire(1, 0)
    before = admissions
    @writer.exec("UPDATE rooms SET user_id=2 WHERE id=11")
    client.subscribe(room_id: 11)
    control(client, "reject_subscription")
    assert_equal before, admissions
    counts(0)
    assert_nil client.receive(now)
  end

  def test_unsubscribe
    survivor_after(:unsubscribe)
  end

  def test_abrupt_close
    survivor_after(:close)
  end

  def test_active_policy_invalidation
    revoked = watch(connect, 11)
    other = watch(connect(2), 22)
    counts(2)
    peer_client = peer_watch
    assert_equal [ 3, 2, 2 ], Database.counts
    warn "two Cable processes: subscriptions/backends/local slots=#{Database.counts.inspect}"
    paused = connect
    entered, @release = Queue.new, Queue.new
    CableProbe.pause = [ entered, @release ]
    paused.subscribe(room_id: 11)
    assert entered.pop(timeout: 5)
    before = authorization
    @writer.exec("UPDATE rooms SET user_id=2 WHERE id=11")
    deadline = now + 10
    [ revoked, peer_client ].each { |c| unavailable(c, deadline) }
    peer_retired(deadline)
    retire(1, 1)
    warn "idle transfer: unavailable; policy/SQL #{before.inspect} -> #{authorization.inspect}"
    assert_equal before.first + 1, total(:policy)
    assert_operator total(:sql), :>, before.last
    refute CableProbe.events.any? { |kind, cached| kind == :sql && cached }
    @release << true
    control(paused, "confirm_subscription")
    unavailable(paused, now + 10)
    retire(1, 1)
    assert_equal [ 3, 2 ], admissions
    warn "two idle denials; paused stale allow denied after confirmation; local starts/dispatches=#{admissions.inspect}"
    count = admissions
    revoked.subscribe(room_id: 11)
    control(revoked, "reject_subscription")
    assert_equal count, admissions
    new_owner = watch(connect(2), 11)
    change(new_owner, 1, "UPDATE messages SET body='new owner' WHERE room_id=$1 AND id=50")
    change(other, 1, "UPDATE messages SET body='still here' WHERE room_id=$1 AND id=101")
    assert_nil revoked.receive(now)
    assert_nil peer_client.receive(now)
    assert_nil paused.receive(now)
    assert_nil new_owner.receive(now)
    @writer.exec("UPDATE rooms SET user_id=1 WHERE id=11")
    unavailable(new_owner, now + 10)
    retire(1, 1)
    denied_id = revoked.identifier
    watch(revoked, 11)
    refute_equal denied_id, revoked.identifier
    warn "regrant: fresh nonce, authorized snapshot rev=0"
  end

  def test_idle_disconnect_after_raising_sibling
    client = connect
    client.subscribe(room_id: 11, channel: "RaisingChannel")
    control(client, "confirm_subscription")
    watch(client, 11)
    read_until { |_, idle| idle }
    identifier = client.identifier
    client.close
    deadline = now + 10
    connection, error = CableProbe.failure.pop(timeout: deadline - now)
    assert_instance_of RaisingChannel::Failure, error
    reads = total(:read)
    assert Registry.current.instance_variable_get(:@readers).values.first.thread.join(deadline - now)
    counts(0)
    assert_equal [ 0, 1, reads ], [ total(:callback), total(:unsubscribe), total(:read) ]
    refute connection.__send__(:websocket).alive?
    assert_equal false, connection.transmit(identifier: identifier, message: {})
    warn "sibling raised; no query callback, no renewal, one unsubscribe, dead transport"
  end

  def test_uncertain_channel_is_not_renewed
    CableProbe.ids = []
    heartbeat = connect
    [ :before_stop, :after_start ].each do |loss|
      survivor = watch(connect, 11)
      other = connect
      if loss == :before_stop
        watch(other, 11)
        CableProbe.loss = loss
        other.unsubscribe
      else
        CableProbe.loss = loss
        other.subscribe(room_id: 11)
        control(other, "confirm_subscription")
      end
      targets = loss == :before_stop ? [ survivor ] : [ survivor, other ]
      targets.each do |client|
        assert_equal({ "identifier" => client.identifier, "message" => { "type" => "reset", "stream" => "default" } }, client.receive(now + 8))
      end
      assert_nil CableProbe.loss
      assert Registry.current.instance_variable_get(:@readers).values.first.thread.join(8)
      assert_equal 0, Registry.size
    end
    assert_equal 4, CableProbe.ids.size
    assert_equal 2, CableProbe.events.filter_map { |event, channel| channel if event == :subscribe }.uniq.size
    assert_nil heartbeat.receive(now + 10) { break if Database.counts == [ 4, 0, 0 ] }
    assert_equal [ 4, 0, 0 ], Database.counts
    assert_nil heartbeat.receive(now + 90) { break if Database.counts.first.zero? }
    counts(0)
    CableProbe.ids.clear
  ensure
    CableProbe.loss = nil
    Registry.shutdown
    ids = CableProbe.ids
    CableProbe.ids = nil
    PG.connect(Database.params("kyber_reader")) do |owner|
      ids.each { |id| owner.exec_params("SELECT kyber.unsubscribe($1::bigint)", [ id ]) }
    end
  end

  def test_unclaimed_registration_expires_without_renewal
    client = connect
    id = nil
    PG.connect(Database.params("kyber_reader")) do |owner|
      id = owner.exec_params("SELECT id FROM kyber.subscribe($1::bigint, $2::text)",
        [ SecureRandom.random_number((1 << 63) - 1) + 1, "SELECT id FROM messages" ]).getvalue(0, 0)
      # Cable heartbeats provide a bounded observation point without renewing the lease.
      assert_nil client.receive(now + 10) { break if Database.counts == [ 1, 0, 0 ] }
      assert_equal [ 1, 0, 0 ], Database.counts
    end
    started = now
    assert_nil client.receive(started + 90) { break if Database.counts.first.zero? }
    counts(0)
    id = nil
    warn "unrenewed lease removed after #{(now - started).round(2)}s"
  ensure
    if id
      PG.connect(Database.params("kyber_reader")) { |owner| owner.exec_params("SELECT kyber.unsubscribe($1::bigint)", [ id ]) }
    end
  end

  def test_orphan_recovery
    clients = [ watch(connect, 11), watch(connect, 11) ]
    counts(2)
    pid = Database.admin.exec("SELECT pid FROM pg_stat_activity WHERE application_name='kyber-rails-reader'").values.fetch(0).first
    peer = peer_watch
    assert_equal [ 3, 2, 2 ], Database.counts
    started = now
    assert_equal [ [ "t" ] ], Database.admin.exec_params(<<~SQL, [ pid ]).values
      SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE pid=$1 AND datname=current_database()
        AND application_name='kyber-rails-reader' AND usename='kyber_reader'
    SQL
    @writer.exec("UPDATE messages SET body='recovered' WHERE id=50")
    clients.each { |client| data(client, 1, started + 15) }
    assert_equal 2, Registry.size
    assert_equal 0, CableProbe.events.count { |event| event == [ :write, "reset" ] }
    assert_equal 2, total(:listen)
    data(peer, 1)
    change(peer, 2, "UPDATE messages SET body='peer survivor' WHERE room_id=$1 AND id=50")
    clients.each { |client| data(client, 2) }
    clients.each(&:unsubscribe)
    assert Registry.current.instance_variable_get(:@readers).values.first.thread.join(10)
    old = clients.first.identifier
    offset = CableProbe.events.size
    replacement = watch(clients.first, 11)
    refute_equal old, replacement.identifier
    order = CableProbe.events.drop(offset).map(&:first) & [ :listen, :subscribe, :write ]
    assert_equal [ :listen, :subscribe, :write ], order
    assert_equal [ :policy, :listen, :policy, :subscribe ], CableProbe.events.drop(offset).map(&:first).select { |e| [ :policy, :listen, :subscribe ].include?(e) }
    replacement.unsubscribe
    assert Registry.current.instance_variable_get(:@readers).values.first.thread.join(10)
    assert_equal 5, total(:unsubscribe)
    peer.unsubscribe
    peer_retired(now + 10)
    assert_equal [ 0, 0 ], Database.counts.last(2)
    warn "fresh LISTEN and allow before replacement snapshot; orphan counts=#{Database.counts.inspect}"
    unless Database.counts.first.zero?
      # Cable heartbeats are independent of Kyber and cannot renew the lost channel.
      frame = peer.receive(started + 90) { break if Database.counts.first.zero? }
      assert_nil frame
    end
    counts(0)
    warn "orphan cleanup after #{(now - started).round(2)}s"
  end

  def test_large_cable_snapshot
    @writer.exec("UPDATE messages SET body=repeat('x', 22000) WHERE room_id=11")
    bytes = Database.expected_rows(11).sum { |row| row.fetch("body").bytesize }
    warn "projected body bytes=#{bytes}"
    assert_operator bytes, :>, 1 << 20
    CableProbe.bodies = []
    client = watch(connect, 11)
    assert_operator client.message_bytes, :>, 1 << 20
    change(client, 1, "UPDATE messages SET body='after' WHERE room_id=$1 AND id=50")
  ensure
    snapshot = CableProbe.bodies&.find { |body| body.key?("rows") }
    warn "Kyber snapshot rows=#{snapshot&.fetch('rows')&.size} body bytes=#{snapshot&.fetch('rows')&.sum { |row| row[1].bytesize }}"
  end

  def test_escaped_delta_reaches_both_identifiers
    survivor = watch(connect, 11)
    target = connect
    target.subscribe(room_id: 11, nonce: "x" * 8_000)
    control(target, "confirm_subscription")
    data(target, 0)
    delta = change(survivor, 1, "UPDATE messages SET body=repeat('<',174000) WHERE room_id=$1 AND id=50")
    max = 1 << 20
    assert_operator JSON.generate(delta).bytesize, :<, max
    assert_equal ActiveSupport::JSON.encode(identifier: survivor.identifier, message: delta).bytesize, survivor.message_bytes
    assert_operator survivor.message_bytes, :<=, max
    assert_equal delta, data(target, 1)
    assert_operator target.message_bytes, :>, max
    target.stop
    retire(1, 1)
    change(survivor, 2, "UPDATE messages SET body='after' WHERE room_id=$1 AND id=50")
    assert_nil target.receive(now)
  end

  %i[overflow missing extra nontext].each do |kind|
    define_method("test_invalid_projection_#{kind}") do
      client = watch(connect, 11)
      id = client.identifier
      row = client.streams.fetch("default")[:rows].first.dup
      case kind
      when :overflow then row[0] = "51"
      when :missing then row.pop
      when :extra then row << "not projected"
      when :nontext then row[1] = 12
      end
      patch = { "stream" => "default", "type" => "delta", "rev" => 1, "edits" => [ [ "a", 0, row ] ] }
      assert_equal 0.25, client.consume("identifier" => id, "message" => patch)
      assert_nil client.rows
      assert_nil client.identifier
      retire(1, 0)
      client.retry_subscription
      refute_equal id, client.identifier
      control(client, "confirm_subscription")
      assert_nil client.consume(client.receive(now + 20))
      assert_equal Database.expected_rows(11), client.rows
      change(client, 1, "UPDATE messages SET body=NULL WHERE room_id=$1 AND id=50")
      assert_nil client.rows.first.fetch("body")
    end
  end

  def test_client_recovery
    client = watch(connect, 11)
    stale = client.identifier
    gap = { "identifier" => stale, "message" => { "stream" => "default", "type" => "delta", "edits" => [], "rev" => 2 } }
    assert_equal 0.25, client.consume(gap)
    assert_nil client.rows
    retire(1, 0)
    assert_nil client.consume(gap)
    client.retry_subscription
    refute_equal stale, client.identifier
    control(client, "confirm_subscription")
    snapshot = client.receive(now + 20)
    assert_nil client.consume(gap)
    assert_nil client.consume(snapshot)
    assert_equal Database.expected_rows(11), client.rows
    assert_equal 0.25, client.consume(snapshot), "duplicate snapshot starts a new incident"
    retire(1, 0)
    [ 1, nil ].each do |delay|
      client.retry_subscription
      control(client, "confirm_subscription")
      # Drop the snapshot to simulate a lost first frame.
      assert_equal "snapshot", client.receive(now + 20).fetch("message").fetch("type")
      result = client.consume(gap.merge("identifier" => client.identifier))
      delay ? assert_equal(delay, result) : assert_nil(result)
      retire(1, 0)
    end
    assert_nil client.retry_subscription
    assert_nil client.rows
    watch(client, 11)
    assert_equal 0.25, client.consume({ "identifier" => client.identifier, "message" => { "type" => "reset" } })
    client.stop
    retire(1, 0)
    assert_nil client.retry_subscription
    assert_nil client.rows
  end

  def test_shared_fanout
    clients = Array.new(11) { connect } << connect(2)
    CableProbe.observer = PG.connect(Database.params("postgres"))
    CableProbe.samples = []
    deadline = now + 20
    clients.each_with_index { |c, i| c.subscribe(room_id: i == 11 ? 22 : 11) }
    clients.each do |c|
      control(c, "confirm_subscription", deadline)
      data(c, 0, deadline)
    end
    counts(12)
    assert_equal [ 12, 12 ], admissions
    assert_equal 1, CableProbe.events.select { |kind, _| kind == :subscribe }.map(&:last).uniq.size
    before = authorization
    packed = total(:packed)
    deadline = now + 10
    @writer.exec("UPDATE messages SET body='shared' WHERE id=50")
    clients.first(11).each { |c| data(c, 1, deadline) }
    assert_operator total(:packed), :>, packed
    warn "common edit packed sub=-2 envelopes=#{total(:packed) - packed}"
    change(clients.last, 1, "UPDATE messages SET body='other' WHERE room_id=$1 AND id=101")
    clients.each { |c| assert_nil c.receive(now) }
    assert_equal before, authorization
    clients.drop(1).each(&:unsubscribe)
    retire(11, 1)
    change(clients.first, 2, "UPDATE messages SET body='survivor' WHERE room_id=$1 AND id=50")
    clients.first.close
    retire(1, 0)
    samples = CableProbe.samples
    warn "dispatch boundaries: #{samples.map { |s| s.first(3) }.inspect} owners/workers=#{samples.map { |s| s.drop(3) }.uniq.inspect}"
    assert_equal 24, samples.size
    assert_operator samples.map(&:first).max, :<=, 12
    assert_equal 1, samples.map { |s| s[1] }.max
    assert_equal 12, samples.map { |s| s[2] }.max
    assert_equal 1, samples.map { |s| s.drop(3) }.uniq.size
    assert_equal 5, samples.first.drop(3).uniq.size
    assert_equal 12, total(:unsubscribe)
  end

  def test_multiple_identifiers_on_one_socket
    client = watch(connect, 11)
    first = client.identifier
    watch(client, 11)
    refute_equal first, client.identifier
    counts(2)
    client.unsubscribe(first)
    retire(1, 1)
    change(client, 1, "UPDATE messages SET body='second' WHERE room_id=$1 AND id=50")
    client.unsubscribe
    retire(1, 0)
    assert_nil client.receive(now)
  end

  def test_recheck_without_scope_change_and_user_removal
    client = watch(connect, 11)
    before = authorization
    @writer.exec("BEGIN; UPDATE rooms SET user_id=2 WHERE id=11; ROLLBACK")
    original = read_until { |_, idle| idle }.first
    assert_equal before, authorization
    @writer.exec("UPDATE rooms SET user_id=1 WHERE id=11")
    read_until { |ids, idle| idle && ids.one? && ids != original }
    assert_equal [ 1, 2 ], admissions
    assert_equal before.first + 1, total(:policy)
    assert_nil client.receive(now)
    change(client, 1, "UPDATE messages SET body='rechecked' WHERE room_id=$1 AND id=50")
    @writer.exec("DELETE FROM users WHERE id=1")
    unavailable(client, now + 10)
    retire(1, 0)
    assert_nil client.receive(now)
  end

  def test_empty_and_startup_commit
    @writer.exec("DELETE FROM messages WHERE room_id=11")
    empty = watch(connect, 11)
    assert_empty empty.rows
    starting = connect
    entered, @release = Queue.new, Queue.new
    CableProbe.pause = [ entered, @release ]
    starting.subscribe(room_id: 11)
    assert entered.pop(timeout: 5)
    @writer.exec("INSERT INTO messages VALUES (55,11,'startup','2026-12-16 10:00:00')")
    @release << true
    control(starting, "confirm_subscription")
    data(starting, 0, now + 20)
    data(empty, 1)
    assert_equal empty.rows, starting.rows
  end

  private

  def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)

  def read_until
    deadline = now + 10
    loop do
      event = CableProbe.reads.pop(timeout: deadline - now)
      assert event, "missing read boundary"
      return event if yield(*event)
    end
  end

  def unavailable(client, deadline)
    assert_equal({ "identifier" => client.identifier, "message" => { "type" => "error", "code" => "unavailable", "stream" => "default" } }, client.receive(deadline))
  end

  def peer_watch
    @peer = IO.popen([ RbConfig.ruby, "-Ilib:test", File.expand_path("support/app.rb", __dir__), Database.directory ], "r+")
    assert IO.select([ @peer ], nil, nil, 10)
    port, session = JSON.parse(@peer.readline)
    watch(connect(1, port, session), 11)
  end

  def peer_retired(deadline)
    @peer.puts "retire"
    assert IO.select([ @peer ], nil, nil, deadline - now)
    assert_equal "0", @peer.readline.strip
  end

  def stop_peer
    @peer.close_write
    unless IO.select([ @peer ], nil, nil, 10) && @peer.eof?
      Process.kill("KILL", @peer.pid)
      flunk "peer teardown timed out"
    end
  ensure
    @peer.close
    assert_predicate $?, :success?
    warn "peer Puma and reader exited"
  end

  def total(event) = CableProbe.events.count { |kind, _| kind == event }
  def admissions = [ total(:start), total(:subscribe) ]
  def authorization = [ total(:policy), total(:sql) ]

  def retire(number, remaining)
    deadline = now + 10
    number.times { assert CableProbe.retired.pop(timeout: deadline - now), "retirement timed out" }
    if remaining.zero?
      assert Registry.current.instance_variable_get(:@readers).values.first.thread.join(deadline - now)
    else
      # kyber.server reports worker statistics, not a synchronous unsubscribe receipt.
      CableProbe.reads.clear
      read_until { |ids, idle| idle && ids.size == remaining }
    end
    counts(remaining)
  end

  def survivor_after(action)
    first = watch(connect, 11)
    survivor = watch(connect, 11)
    counts(2)
    first.public_send(action)
    retire(1, 1)
    change(survivor, 1, "UPDATE messages SET body='survivor' WHERE room_id=$1 AND id=50")
    survivor.close
    retire(1, 0)
    assert_nil first.receive(now) if action == :unsubscribe
    assert_equal 2, total(:unsubscribe)
  end

  def counts(n)
    actual = Database.counts
    warn "subscriptions/backends/slots=#{actual.inspect}"
    assert_equal [ n, n.zero? ? 0 : 1, n ], actual
  end

  def connect(user = 1, port = @port, session = CableConnection::SESSIONS.fetch(user))
    client = CableClient.new(port, session)
    @clients << client
    assert_equal({ "type" => "welcome" }, client.receive(now + 10))
    assert_equal "actioncable-v1-json", client.protocol
    warn "welcome #{client.protocol}"
    client
  end

  def control(client, type, deadline = now + 10)
    assert_equal({ "identifier" => client.identifier, "type" => type }, client.receive(deadline))
    warn type
  end

  def watch(client, room)
    deadline = now + 20
    client.subscribe(room_id: room)
    control(client, "confirm_subscription", deadline)
    data(client, 0, deadline)
    client
  end

  def change(client, revision, sql)
    @writer.exec_params(sql, [ client.room_id ])
    data(client, revision)
  end

  def data(client, revision, deadline = now + 10)
    envelope = client.receive(deadline)
    refute_nil envelope, "missing #{revision.zero? ? 'snapshot' : 'delta'} for revision #{revision}"
    assert_equal %w[identifier message], envelope.keys.sort
    assert_equal client.identifier, envelope.fetch("identifier")
    frame = envelope.fetch("message")
    assert_equal revision, frame["rev"], frame["type"]
    client.apply(frame)
    assert_equal Database.expected_rows(client.room_id), client.rows
    warn "room=#{client.room_id} #{frame['type']} rev=#{revision} count=#{client.rows.size} first=#{client.rows.first&.fetch('id')} oracle=match"
    frame
  end
end
