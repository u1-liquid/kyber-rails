module Kyber
  module Rails
    class InvalidQuery < StandardError; end

    class Query < Data.define(:sql, :columns, :limit, :connection_parameters)
      INTEGER_TYPES = [20, 23].freeze
      TYPES = [*INTEGER_TYPES, 25, 1043, 1114, 1184].freeze

      def self.compile(relation)
        raise InvalidQuery unless relation.is_a?(::ActiveRecord::Relation) && !relation.loaded?
        model = relation.model
        pool = model.connection_pool
        raise InvalidQuery unless pool.equal?(::ActiveRecord::Base.connection_pool) && pool.role == :writing && pool.shard == :default
        raise InvalidQuery unless model.primary_key == "id" && /\A[a-z_][a-z0-9_]*\z/.match?(model.table_name)
        raise InvalidQuery unless (relation.values.keys - %i[where select order limit]).empty?
        limit = relation.limit_value
        raise InvalidQuery unless limit.is_a?(Integer) && limit.between?(1, 50)

        pool.with_connection do |db|
          raise InvalidQuery unless db.adapter_name == "PostgreSQL" && !db.transaction_open?
          config = pool.db_config.configuration_hash.compact
          params = connection_params(config)
          db.uncached do
            validate_primary(db, model.table_name, params)
            columns = projection(relation)
            validate_order(relation)
            validate_filter(relation)
            new(sql: relation.to_sql.dup.freeze, columns: columns, limit: limit, connection_parameters: params)
          end
        end
      rescue ::ActiveRecord::ActiveRecordError, KeyError, RangeError
        raise InvalidQuery, cause: nil
      end

      class << self
        private

        def connection_params(config)
          params = config.slice(*PG::Connection.conndefaults_hash.keys)
          params[:user] = config.fetch(:username)
          params[:dbname] = config.fetch(:database)
          params[:application_name] = "kyber-rails-reader"
          raise InvalidQuery unless params[:host].present? && !params.key?(:options)
          params.transform_values { |value| value.to_s.dup.freeze }.freeze
        end

        def validate_primary(db, table, params)
          name = db.quote(table)
          row = db.select_one(<<~SQL)
            SELECT current_user AS login, current_database() AS db,
                   current_user = session_user AND NOT pg_is_in_recovery()
                   AND current_setting('search_path') = 'public'
                   AND current_setting('TimeZone') = 'UTC'
                   AND current_setting('DateStyle') = 'ISO, MDY'
                   AND current_setting('client_encoding') = 'UTF8'
                   AND current_setting('server_encoding') = 'UTF8'
                   AND c.relkind = 'r' AND c.relpersistence = 'p' AND NOT c.relrowsecurity
                   AND NOT c.relispartition AND NOT c.relhassubclass
                   AND c.relnamespace = 'public'::regnamespace AS valid
            FROM pg_catalog.pg_class c WHERE c.oid = to_regclass(#{name})
          SQL
          raise InvalidQuery unless row && row["valid"] && row["login"] == params[:user] && row["db"] == params[:dbname]
        end

        def projection(relation)
          names = relation.select_values
          raise InvalidQuery unless names.include?(:id) && names.uniq == names
          names.map do |name|
            raise InvalidQuery unless name.is_a?(Symbol)
            oid = relation.model.columns_hash.fetch(name.to_s).sql_type_metadata.oid
            raise InvalidQuery unless (name == :id ? INTEGER_TYPES : TYPES).include?(oid)
            [name.to_s.freeze, oid].freeze
          end.freeze
        end

        def validate_order(relation)
          names = relation.order_values.map do |node|
            raise InvalidQuery unless node.instance_of?(::Arel::Nodes::Ascending) || node.instance_of?(::Arel::Nodes::Descending)
            column = node.expr
            raise InvalidQuery unless base_column?(column, relation.model) && relation.select_values.include?(column.name.to_sym)
            column.name
          end
          raise InvalidQuery unless names.last == "id" && names.uniq == names
        end

        def validate_filter(relation)
          node = relation.where_clause.ast
          predicates = node.instance_of?(::Arel::Nodes::And) ? node.children : [node]
          raise InvalidQuery if predicates.empty?
          predicates.each do |predicate|
            raise InvalidQuery unless predicate.instance_of?(::Arel::Nodes::Equality) && base_column?(predicate.left, relation.model)
            column = relation.model.columns_hash.fetch(predicate.left.name)
            bind = predicate.right
            raise InvalidQuery unless INTEGER_TYPES.include?(column.sql_type_metadata.oid) &&
              bind.is_a?(::ActiveRecord::Relation::QueryAttribute) && bind.value_before_type_cast.is_a?(Integer) &&
              bind.value_for_database == bind.value_before_type_cast
          end
        end

        def base_column?(column, model)
          column.instance_of?(::Arel::Attributes::Attribute) && column.relation == model.arel_table
        end
      end
    end
  end
end
