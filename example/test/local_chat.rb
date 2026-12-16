require "minitest/autorun"
require "kyber-rails"
require "support/database"
require "rack"
require "puma"

class LocalChatTest < Minitest::Test
  def test_chat_in_private_cluster
    Database.prepare!
    Database.admin.exec("CREATE DATABASE chat")
    PG.connect(**Database.params("postgres"), dbname: "chat") do |db|
      db.exec(File.read(File.expand_path("../db/setup.sql", __dir__)))
    end
    ENV["PGHOST"] = Database.directory
    app, = Rack::Builder.parse_file(File.expand_path("../config.ru", __dir__))
    server = Puma::Server.new(app)
    server.add_tcp_listener("127.0.0.1", 0)
    thread = server.run
    env = { "CHAT_URL" => "http://127.0.0.1:#{server.connected_ports.first}", "CHAT_SOCKET" => Database.directory }
    assert system(env, "node", "--test", File.join(__dir__, "chat.test.js"))
  ensure
    server&.stop(true)
    ActionCable.server.restart if defined?(ActionCable)
    Kyber::Rails::Registry.shutdown
    refute thread&.alive?
    PG.connect(**Database.params("postgres"), dbname: "chat") do |db|
      assert_equal [ 0, 0, 0 ], Database.counts(db)
    end
  end
end
