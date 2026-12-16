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
        raise InvalidQuery unless role.nil? || (role.is_a?(String) && !role.empty? && !role.include?("\0"))
        raise InvalidQuery if materializes_ids?(relation)
        pool = relation.model.connection_pool
        raise InvalidQuery unless pool.role == :writing
        pool.with_connection do |db|
          raise InvalidQuery unless db.adapter_name == "PostgreSQL" && !db.transaction_open?
          config = pool.db_config.configuration_hash.compact
          settings = Settings.normalize(settings)
          params = config.slice(*PG::Connection.conndefaults_hash.keys)
          Settings.normalize(Settings.startup(params[:options], strict: true)).each do |key, value|
            raise InvalidQuery unless settings.fetch(key) == value
          end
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
            raise InvalidQuery unless role.nil? || role == principal
            path = identity.fetch("path")
            raise InvalidQuery unless path == config.fetch(:schema_search_path, "public")
            raise InvalidQuery if settings.key?("search_path") && settings["search_path"] != path
            config.fetch(:variables, {}).each do |name, value|
              raise InvalidQuery unless settings.fetch(name.to_s.downcase) == value.to_s
            end
            settings.each do |name, value|
              raise InvalidQuery unless db.select_value("SELECT pg_catalog.current_setting(#{db.quote(name)}, true)") == value
            end
            owner = relation.model
            executor = executor_for(owner, pool, identity, settings)
            Client.new(connection: params).build(relation.to_sql, [], settings.merge("search_path" => path),
              principal == raw.user ? nil : principal, pool: pool, executor: executor)
          end
        end
      rescue ::ActiveRecord::ActiveRecordError, KeyError, ArgumentError, PG::Error
        raise InvalidQuery, cause: nil
      end

      # Mirror Rails 8.1 apply_join_dependency before even a cached to_sql can pin IDs.
      def self.materializes_ids?(relation)
        return false unless relation.eager_loading? && relation.group_values.empty? && relation.has_limit_or_offset?
        eager = relation.eager_load_values | relation.includes_values
        joins = relation.send(:select_association_list, relation.joins_values + relation.left_outer_joins_values)
        [ eager, joins ].any? do |associations|
          relation.construct_join_dependency(associations, nil).reflections.any?(&:collection?)
        end
      end
      private_class_method :materializes_ids?

      def self.executor_for(owner, pool, identity, settings)
        lambda do |checking, &work|
          runner = proc do
            next work.call unless checking
            ::ActiveRecord::Base.connected_to(role: pool.role, shard: pool.shard) do
              raise InvalidQuery unless owner.connection_pool.equal?(pool)
              pool.with_connection do |connection|
                raise InvalidQuery if connection.transaction_open?
                connection.uncached do
                  raise InvalidQuery unless connection.select_rows("SELECT current_user, session_user, current_setting('search_path')").first ==
                    identity.values_at("principal", "login", "path")
                  settings.each do |name, value|
                    raise InvalidQuery unless connection.select_value("SELECT pg_catalog.current_setting(#{connection.quote(name)}, true)") == value
                  end
                  work.call
                end
              end
            end
          end
          defined?(::Rails.application) && ::Rails.application ? ::Rails.application.executor.wrap(&runner) : runner.call
        end
      end
      private_class_method :executor_for
    end
  end
end
