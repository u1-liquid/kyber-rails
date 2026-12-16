require "test_helper"
require "support/app"
require "support/cable_client"
require "puma"

class Score < ApplicationRecord; end

class LeaderboardChannel < ActionCable::Channel::Base
  include Kyber::Rails::Channel

  def subscribed
    scope = Score.select("player, sum(points)::int AS total").group(:player).order("total DESC, player").limit(2)
    stream_from_query(scope, stream: "leaders")
    stream_from_query(scope.limit(1), stream: "winner")
  end
end

class LeaderboardTest < Minitest::Test
  SQL = "SELECT player, sum(points)::int AS total FROM scores GROUP BY player ORDER BY total DESC, player LIMIT 2"

  def setup
    App.boot!
    Database.admin.exec(<<~SQL)
      CREATE TABLE scores(player text, points int);
      GRANT SELECT ON scores TO kyber_reader;
      GRANT INSERT ON scores TO kyber_writer;
      INSERT INTO scores VALUES ('Ada',40),('Ada',50),('Lin',80),('Jo',75);
    SQL
  end

  def teardown
    Kyber::Rails::Registry.shutdown
    assert_equal [ 0, 0, 0 ], Database.counts
  ensure
    Database.admin.exec("DROP TABLE IF EXISTS scores")
  end

  def test_client_without_version_privilege
    PG.connect(Database.params("kyber_reader")) do |reader|
      assert_raises(PG::InsufficientPrivilege) { reader.exec("SELECT kyber.version()") }
      assert_equal [ [ "Ada", "90" ], [ "Lin", "80" ] ], reader.exec(SQL).values
    end
    client = Kyber::Client.new(connection: Database.params("kyber_reader"))
    events = Queue.new
    handle = client.subscribe(SQL) { |event| events << event }
    assert_ranking(events)
    2.times { handle.stop }
    assert_equal [ 0, 0, 0 ], Database.counts
  ensure
    handle&.stop
    client&.close
  end

  def test_many_shared_subscriptions
    client = Kyber::Client.new(connection: Database.params("kyber_reader"))
    events = Queue.new
    64.times do |index|
      client.subscribe(SQL) { |event| events << [ index, event.fetch("rows") ] }
    end
    received = 64.times.map { events.pop(timeout: 10) || flunk("missing snapshot") }
    assert_equal (0...64).to_a, received.map(&:first).sort
    received.each { |_, rows| assert_equal [ [ "Ada", 90 ], [ "Lin", 80 ] ], rows }
    warn "before 65th: #{Database.counts.inspect}"
    assert_equal [ 64, 1, 64 ], Database.counts
    client.subscribe(SQL) { |event| events << event }
    assert_equal [ [ "Ada", 90 ], [ "Lin", 80 ] ], events.pop(timeout: 10).fetch("rows")
    assert_equal [ 65, 1, 65 ], Database.counts
  ensure
    client&.close
  end

  def assert_ranking(events)
    rows = []
    PG.connect(Database.params("kyber_reader")) do |oracle|
      [ [ [ "Ada", 90 ], [ "Lin", 80 ] ], [ [ "Jo", 100 ], [ "Ada", 95 ] ] ].each_with_index do |expected, rev|
        Database.writer.exec("INSERT INTO scores VALUES ('Jo',25),('Ada',5)") if rev == 1
        event = events.pop(timeout: 10)
        warn "leaderboard #{event.inspect}"
        assert_equal rev, event.fetch("rev", nil), event.inspect
        case event.fetch("type")
        when "snapshot"
          assert_equal [ [ "player", 25 ], [ "total", 23 ] ], event.fetch("cols")
          rows = event.fetch("rows").dup
        when "delta"
          event.fetch("edits").each do |op, i, value|
            case op
            when "r" then rows.delete_at(i)
            when "a" then rows.insert(i, value)
            when "m" then rows.insert(value, rows.delete_at(i))
            else flunk op
            end
          end
        else flunk event.inspect
        end
        assert_equal expected, rows
        assert_equal oracle.exec(SQL).values, rows.map { |row| row.map(&:to_s) }
      end
    end
  end

  def test_websocket
    Database.reset!
    server = Puma::Server.new(App.instance)
    server.add_tcp_listener("127.0.0.1", 0)
    server.run
    socket = CableClient.new(server.connected_ports.first, CableConnection::SESSIONS.fetch(1))
    receive = -> { socket.receive(Process.clock_gettime(Process::CLOCK_MONOTONIC) + 10) }
    assert_equal "welcome", receive.call.fetch("type")
    id = socket.subscribe(room_id: 11, channel: "LeaderboardChannel")
    assert_equal "confirm_subscription", receive.call.fetch("type")
    PG.connect(Database.params("kyber_reader")) do |oracle|
      2.times do |rev|
        Database.writer.exec("INSERT INTO scores VALUES ('Jo',25),('Ada',5)") if rev == 1
        expected = oracle.exec(SQL).values
        2.times do
          envelope = receive.call
          assert_equal id, envelope.fetch("identifier")
          warn "cable #{envelope.inspect}"
          assert_equal rev, envelope.fetch("message").fetch("rev")
          assert_nil socket.consume(envelope)
        end
        assert_equal expected, socket.streams.fetch("leaders").fetch(:rows)
        assert_equal expected.take(1), socket.streams.fetch("winner").fetch(:rows)
      end
    end
  ensure
    socket&.close
    server&.stop(true)
    ActionCable.server.restart
  end

  def test_relation
    relation = Score.select("player, sum(points)::int AS total").group(:player).order("total DESC, player").limit(2)
    warn relation.to_sql
    relation.load
    assert_equal relation.to_sql, Kyber::Rails::Query.compile(relation).sql
    events = Queue.new
    handle = Kyber.subscribe(relation) { |event| events << event }
    assert_ranking(events)
  ensure
    handle&.stop
  end
end
