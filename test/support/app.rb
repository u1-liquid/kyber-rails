require "kyber-rails"
require "rails"
require "active_record"
require "action_controller/railtie"
require "action_cable/engine"
require "digest"
require "support/database"

class App < Rails::Application
  config.load_defaults 8.1
  config.eager_load = false
  config.logger = ActiveSupport::Logger.new(nil)
  config.secret_key_base = SecureRandom.hex(64)
  config.action_cable.mount_path = nil

  def self.boot!
    return if initialized?
    Database.prepare!
    config.root = Database.directory
    initialize!
    ActionCable.server.config.cable = { "adapter" => "async" }
    ActionCable.server.config.connection_class = -> { CableConnection }
    routes.draw { mount ActionCable.server => "/cable" }
    params = Database.params("kyber_reader")
    ActiveRecord::Base.establish_connection(adapter: "postgresql", database: params[:dbname],
      host: params[:host], port: params[:port], username: params[:user], schema_search_path: "public",
      encoding: "unicode", pool: 8, checkout_timeout: 2)
  end
end

class ApplicationRecord < ActiveRecord::Base
  primary_abstract_class
end

class User < ApplicationRecord
  has_many :rooms, inverse_of: :user
end

class Room < ApplicationRecord
  belongs_to :user, inverse_of: :rooms
  has_many :messages
end

class Message < ApplicationRecord
  belongs_to :room
  class_attribute :writes, default: 0
  after_commit { Message.writes += 1 }
end

module RoomAccess
  extend self

  def keys(user_id:, room_id:)
    [ "user:#{user_id}", "room:#{room_id}" ].map { |s| Digest::SHA256.hexdigest(s).freeze }.freeze
  end

  def ready?
    fresh do |db|
      definitions = db.select_rows(<<~SQL)
        SELECT c.relname, t.tgname, t.tgtype, encode(t.tgargs, 'hex'), p.prosrc
        FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid JOIN pg_proc p ON p.oid=t.tgfoid
        WHERE t.tgrelid IN ('public.users'::regclass, 'public.rooms'::regclass)
          AND t.tgfoid='public.signal_access()'::regprocedure AND t.tgenabled IN ('O','A')
          AND t.tgqual IS NULL AND t.tgattr=''::int2vector AND p.proconfig=ARRAY['search_path=pg_catalog']
          AND current_setting('session_replication_role')='origin' AND NOT pg_is_in_recovery()
        ORDER BY 1,2
      SQL
      definitions == %w[rooms users].flat_map do |table|
        [ [ table, "acl_all", 32, "", Database::FUNCTION ],
         [ table, "acl_row", 29, "#{table.chop}:\0".unpack1("H*"), Database::FUNCTION ] ]
      end
    end
  end

  def call(user_id:, room_id:)
    fresh do
      user = User.find(user_id)
      user.rooms.reset
      user.rooms.find(room_id).id == room_id
    end
  rescue ActiveRecord::RecordNotFound
    false
  end

  private

  def fresh(&block)
    ApplicationRecord.connected_to(role: :writing) do
      ApplicationRecord.with_connection do |db|
        next false if db.transaction_open?
        ApplicationRecord.uncached { block.call(db) }
      end
    end
  end
end

class CableConnection < ActionCable::Connection::Base
  identified_by :current_user
  SESSIONS = { 1 => SecureRandom.hex, 2 => SecureRandom.hex }.freeze

  def connect
    id = SESSIONS.key(request.cookies["session"])
    reject_unauthorized_connection unless id
    self.current_user = User.find(id)
    current_user.rooms.load
  end
end

class MessagesChannel < ActionCable::Channel::Base
  include Kyber::Rails::Channel

  private

  def subscribed
    id = params[:room_id]
    return reject unless /\A[1-9][0-9]{0,18}\z/.match?(id.to_s) && id.to_i <= 9_223_372_036_854_775_807
    return reject if ApplicationRecord.with_connection(&:transaction_open?)

    ApplicationRecord.uncached do
      user = User.find(connection.current_user.id)
      user.rooms.reset
      room = user.rooms.find(id)
      stream_from_query room.messages.select(:id, :body, :created_at)
                            .order(created_at: :desc, id: :desc).limit(50),
                        policy: RoomAccess, context: { user_id: user.id, room_id: room.id }
    end
  rescue ActiveRecord::RecordNotFound
    reject
  end
end

if $PROGRAM_NAME == __FILE__
  require "puma"
  Database.attach_reader!(ARGV.fetch(0))
  if ARGV[1] == "fork"
    registry = Kyber::Rails::Registry
    parent = registry.current
    pid = fork do
      at_exit do
        raise "exit did not release reader" unless registry.size.zero? && !registry.current.instance_variable_get(:@readers).values.first
        ActiveRecord::Base.connection_handler.clear_all_connections!
      end
      raise "inherited registry" if registry.current.equal?(parent)
      App.boot!
      query = Kyber::Rails::Query.compile(Message.where(room_id: 11).select(:id).order(id: :desc).limit(1))
      frames = Queue.new
      context = { user_id: 1, room_id: 11 }
      registry.start(query, policy: RoomAccess, context: context, keys: RoomAccess.keys(**context), alive: -> { true }) do |frame|
        frames << frame
      end
      raise "missing child snapshot" unless frames.pop(timeout: 15)&.fetch("rows") == [ [ "50" ] ]
      raise "inactive child" unless registry.size == 1
      exit 0
    end
    Process.wait(pid)
    raise "fork probe failed" unless $?.success? && registry.current.equal?(parent) && parent.size.zero?
    exit 0
  end
  App.boot!
  server = Puma::Server.new(App.instance)
  server.add_tcp_listener("127.0.0.1", 0)
  thread = server.run
  begin
    STDOUT.sync = true
    puts JSON.generate([ server.connected_ports.first, CableConnection::SESSIONS.fetch(1) ])
    while STDIN.gets
      reader = Kyber::Rails::Registry.current.instance_variable_get(:@readers).values.first
      raise "peer reader did not retire" if reader && !reader.thread.join(8)
      puts Kyber::Rails::Registry.size
    end
  ensure
    server.stop(true)
    ActionCable.server.restart
    Kyber::Rails::Registry.shutdown
    ActiveRecord::Base.connection_handler.clear_all_connections!
    raise "peer still active" if thread.alive?
  end
end
