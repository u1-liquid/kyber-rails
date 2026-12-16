require "kyber-rails"
require "rails"
require "active_record"
require "action_controller/railtie"
require "action_cable/engine"

class Chat < Rails::Application
  config.root = __dir__
  config.load_defaults 8.1
  config.eager_load = false
  config.enable_reloading = false
  config.secret_key_base = SecureRandom.hex(64)
  config.logger = ActiveSupport::Logger.new($stdout)
  config.log_level = :warn
  config.public_file_server.enabled = true
  config.action_cable.mount_path = nil
  config.hosts = [ "localhost", "127.0.0.1" ]
end

Chat.initialize!
ActiveRecord::Base.establish_connection(
  adapter: "postgresql", host: ENV.fetch("PGHOST", "db"), database: "chat",
  username: "chat_app", password: "demo-only", encoding: "unicode",
  schema_search_path: "public", pool: 8, checkout_timeout: 2, connect_timeout: 4
)
ActionCable.server.config.cable = { "adapter" => "async" }
ActionCable.server.config.connection_class = -> { ChatConnection }
Chat.routes.draw do
  root "messages#index"
  post "messages", to: "messages#create"
  mount ActionCable.server => "/cable"
end
use Rack::Static, urls: { "/actioncable.js" => "/actioncable.esm.js" },
    root: Gem.loaded_specs.fetch("actioncable").full_gem_path + "/app/assets/javascripts"
run Chat.instance
