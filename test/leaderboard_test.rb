require "test_helper"
require "support/app"

class Score < ApplicationRecord; end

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
    assert_equal [0, 0, 0], Database.counts
    Database.admin.exec("DROP TABLE scores")
  end

  def test_client
    client = Kyber::Client.new(connection: Database.params("kyber_reader"))
    events = Queue.new
    handle = client.subscribe(SQL) { |event| events << event }
    assert_ranking(events)
  ensure
    handle&.stop
    client&.close
  end

  def assert_ranking(events)
    rows = []
    PG.connect(Database.params("kyber_reader")) do |oracle|
      [[["Ada", 90], ["Lin", 80]], [["Jo", 100], ["Ada", 95]]].each_with_index do |expected, rev|
        Database.writer.exec("INSERT INTO scores VALUES ('Jo',25),('Ada',5)") if rev == 1
        event = events.pop(timeout: 10)
        warn "leaderboard #{event.inspect}"
        assert_equal rev, event.fetch("rev")
        case event.fetch("type")
        when "snapshot"
          assert_equal [["player", 25], ["total", 23]], event.fetch("cols")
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
