module Kyber
  def self.subscribe(relation, settings: {}, role: nil, &block)
    raise ArgumentError unless block
    Client.watch(Rails::Query.compile(relation, settings: settings, role: role), &block)
  end

  module Rails
    class InvalidQuery < StandardError; end

    class Query
      def self.compile(relation, settings: {}, role: nil)
        raise InvalidQuery unless relation.is_a?(::ActiveRecord::Relation)
        pool = relation.model.connection_pool
        raise InvalidQuery unless pool.role == :writing
        pool.with_connection do |db|
          raise InvalidQuery unless db.adapter_name == "PostgreSQL" && !db.transaction_open?
          config = pool.db_config.configuration_hash.compact
          settings = Settings.normalize(settings)
          params = config.slice(*PG::Connection.conndefaults_hash.keys)
          params[:user] = config.fetch(:username)
          params[:dbname] = config.fetch(:database)
          raw = db.raw_connection
          raise InvalidQuery unless raw.transaction_status == PG::PQTRANS_IDLE && raw.host == params.fetch(:host) &&
            raw.port == Integer(params.fetch(:port, 5432)) && raw.db == params[:dbname] && raw.user == params[:user]
          params[:port] = raw.port
          db.uncached do
            identity = db.select_one(<<~SQL)
              SELECT current_user AS principal, session_user AS login, current_setting('search_path') AS path,
                     NOT pg_is_in_recovery() AND current_setting('TimeZone') = 'UTC'
                     AND current_setting('DateStyle') = 'ISO, MDY' AND current_setting('client_encoding') = 'UTF8'
                     AND current_setting('server_encoding') = 'UTF8' AS valid
            SQL
            raise InvalidQuery unless identity.fetch("valid") && identity.fetch("login") == raw.user
            principal = identity.fetch("principal")
            raise InvalidQuery if role && role != principal
            path = identity.fetch("path")
            raise InvalidQuery unless path == config.fetch(:schema_search_path, "public")
            raise InvalidQuery if settings.key?("search_path") && settings["search_path"] != path
            config.fetch(:variables, {}).each do |name, value|
              raise InvalidQuery unless settings.fetch(name.to_s.downcase) == value.to_s
            end
            settings.each do |name, value|
              raise InvalidQuery unless db.select_value("SELECT pg_catalog.current_setting(#{db.quote(name)}, true)") == value
            end
            executor = lambda do |checking, &work|
              runner = proc do
                next work.call unless checking
                owner = pool.connection_class
                check = proc do
                  raise InvalidQuery unless owner.connection_pool.equal?(pool)
                  pool.with_connection do |connection|
                    raise InvalidQuery if connection.transaction_open?
                    connection.uncached(&work)
                  end
                end
                owner.abstract_class? || owner == ::ActiveRecord::Base ? owner.connected_to(role: pool.role, shard: pool.shard, &check) : check.call
              end
              defined?(::Rails.application) && ::Rails.application ? ::Rails.application.executor.wrap(&runner) : runner.call
            end
            Client.new(connection: params).build(relation.to_sql, [], settings.merge("search_path" => path),
              principal == raw.user ? nil : principal, pool: pool, executor: executor)
          end
        end
      rescue ::ActiveRecord::ActiveRecordError, KeyError, ArgumentError, PG::Error
        raise InvalidQuery, cause: nil
      end
    end
  end
end
