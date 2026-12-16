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

  def test_relation
    relation = Score.select("player, sum(points)::int AS total").group(:player).order("total DESC, player").limit(2)
    warn relation.to_sql
    assert_equal relation.to_sql, Kyber::Rails::Query.compile(relation).sql
  end
end
