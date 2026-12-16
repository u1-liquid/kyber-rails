require "test_helper"
require "support/app"
require "support/cable_client"
require "puma"

class Entry < ApplicationRecord
  def self.live
    with(visible: where(active: true, score: 1..100, label: "雪")).from("visible")
      .joins("JOIN rooms ON rooms.id=visible.room_id")
      .select("token, score, active, label AS echo, label AS echo, row_number() OVER (ORDER BY score, token) AS place")
      .order("score, token")
  end
end

class EntriesChannel < ActionCable::Channel::Base
  include Kyber::Rails::Channel

  def subscribed
    stream_from_query Entry.live
    stream_from_query Entry.select(:label).where(active: true), stream: "duplicates"
    stream_from_query Entry.select("now()"), stream: "refused"
  end
end

class SqlTest < Minitest::Test
  def setup
    App.boot!
    Database.reset!
    Database.admin.exec(<<~SQL)
      CREATE TABLE entries(token uuid, room_id bigint, score int, active boolean, label text, PRIMARY KEY(token, room_id));
      INSERT INTO entries SELECT md5(i::text)::uuid,11,i,true,'雪' FROM generate_series(1,65) i;
      INSERT INTO entries VALUES (md5('66')::uuid,11,1,false,'hidden');
      GRANT SELECT ON entries TO kyber_reader;
      GRANT SELECT, UPDATE ON entries TO kyber_writer;
    SQL
    @client = Kyber::Client.new(connection: Database.params("kyber_reader"))
  end

  def teardown
    @client.close
    Kyber::Rails::Registry.shutdown
    assert_equal [0, 0, 0], Database.counts
  ensure
    Database.admin.exec("DROP TABLE IF EXISTS entries")
  end

  def test_binds_refusal_and_limits
    events = Queue.new
    text = "{雪},\"'\\NULL"
    @client.subscribe("SELECT $1::text, $2::text, $3::text FROM entries WHERE score=1 AND active", params: [text, nil, "NULL"]) { |event| events << event }
    assert_equal [[text, nil, "NULL"]], events.pop(timeout: 10).fetch("rows")
    @client.subscribe("SELECT now() FROM entries") { |event| events << event }
    refused = events.pop(timeout: 10)
    assert_equal ["error", "0A000"], refused.values_at("type", "code")
    refute_empty refused.fetch("error")
    small = Kyber::Client.new(connection: Database.params("kyber_reader"), limits: {rows: 64})
    small.subscribe("SELECT label FROM entries") { |event| events << event }
    assert_equal "error", events.pop(timeout: 10).fetch("type")
  ensure
    small&.close
  end

  def test_external_commits_with_all_consumers
    server = Puma::Server.new(App.instance)
    server.add_tcp_listener("127.0.0.1", 0)
    server.run
    socket = CableClient.new(server.connected_ports.first, CableConnection::SESSIONS.fetch(1))
    receive = -> { socket.receive(Process.clock_gettime(Process::CLOCK_MONOTONIC) + 12) }
    assert_equal "welcome", receive.call.fetch("type")
    socket.subscribe(room_id: 11, channel: "EntriesChannel")
    assert_equal "confirm_subscription", receive.call.fetch("type")
    sources = {}
    {"default" => Entry.live, "duplicates" => Entry.select(:label).where(active: true)}.each do |name, relation|
      ruby, rails = Queue.new, Queue.new
      @client.subscribe(relation.to_sql) { |event| ruby << event }
      Kyber.subscribe(relation) { |event| rails << event }
      sources[name] = [relation.to_sql, {ruby => [], rails => []}]
    end
    PG.connect(Database.params("kyber_reader")) do |oracle|
      [65, 64, 0].each_with_index do |count, rev|
        Database.writer.exec("UPDATE entries SET active=false WHERE score=1") if rev == 1
        Database.writer.exec("UPDATE entries SET active=false") if rev == 2
        (rev.zero? ? 3 : 2).times do
          frame = receive.call.fetch("message")
          if frame["stream"] == "refused"
            assert_equal({"stream" => "refused", "type" => "error", "code" => "unavailable"}, frame)
          else
            socket.apply(frame)
          end
        end
        sources.each do |name, (sql, queues)|
          expected = oracle.exec(sql).values
          assert_equal count, expected.length
          cable = socket.streams.fetch(name)
          assert_equal rev, cable[:rev]
          assert_equal expected, cable[:rows]
          queues.each do |queue, rows|
            event = queue.pop(timeout: 10)
            assert_equal rev, event.fetch("rev"), event.inspect
            if event["type"] == "snapshot"
              assert_equal cable[:cols], event.fetch("cols")
              rows.replace(event.fetch("rows"))
            else
              event.fetch("edits").each do |op, index, value|
                case op
                when "r" then rows.delete_at(index)
                when "a" then rows.insert(index, value)
                when "m" then rows.insert(value, rows.delete_at(index))
                else flunk op
                end
              end
            end
            if name == "default"
              assert_equal expected.map { |uuid, score, active, a, b, place| [uuid, score.to_i, active == "t", a, b, place.to_i] }, rows
            else
              assert_equal expected.tally, rows.tally
            end
          end
        end
      end
    end
  ensure
    socket&.close
    server&.stop(true)
    ActionCable.server.restart
  end
end
