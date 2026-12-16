require_relative "kyber/settings"
require_relative "kyber/core/window"
require_relative "kyber/core/result"
require_relative "kyber/core/publication"
require_relative "kyber/core/reader"
require_relative "kyber/core/registry"

module Kyber
  module Rails
    Registry = Core::Registry # Public shutdown entry point for the shared registry.
  end

  Subscription = Data.define(:connection_parameters, :sql, :params, :settings, :role, :limits, :pool, :executor)

  class Client
    class Watch
      def initialize(handle)
        @handle = handle
      end

      def stop
        @handle.stop
        @handle.join_if_idle
        nil
      end

      def stopped? = @handle.stopped?
    end

    DEFAULTS = { publication_bytes: Core::Publication::MAX_RAW,
                publication_timeout: 5, operation_timeout: 5, first_timeout: 15 }.freeze

    def initialize(connection:, limits: {})
      source = connection.transform_keys(&:to_sym)
      raise ArgumentError unless %i[host dbname user].all? { |key| source[key].is_a?(String) && !source[key].empty? }
      raise ArgumentError if source[:host].include?(",") || source[:dbname].match?(/=|:\/\//) || source.key?(:service)
      source[:port] = Integer(source.fetch(:port, 5432))
      @startup = Settings.normalize(Settings.startup(source.delete(:options), strict: true))
      @connection = source.merge(application_name: "kyber-rails-reader", options: "")
        .transform_values { |v| -v.to_s }.freeze
      raise ArgumentError unless (limits.keys - DEFAULTS.keys).empty? && limits.all? do |key, value|
        (value.is_a?(Integer) || (key.to_s.end_with?("timeout") && value.is_a?(Float) && value.finite?)) && value.positive?
      end
      @limits = DEFAULTS.merge(limits).freeze
      @handles = []
      @lock = Mutex.new
    end

    def build(sql, params, settings, role, pool: nil, executor: nil)
      raise ArgumentError unless sql.is_a?(String) && !sql.empty? && !sql.include?("\0") && params.is_a?(Array)
      raise ArgumentError unless role.nil? || (role.is_a?(String) && !role.empty? && !role.include?("\0"))
      raise ArgumentError if params.any? { |v| v.is_a?(Array) || v.to_s.include?("\0") }
      encoder = PG::TextEncoder::Array.new
      values = @startup.merge(Settings.normalize(settings))
      Subscription.new(@connection, -sql, encoder.encode(params).freeze, values.freeze,
        role && -role, @limits, pool, executor)
    end

    def subscribe(sql, params: [], settings: {}, role: nil, &block)
      raise ArgumentError unless block
      query = build(sql, params, settings, role)
      @lock.synchronize do
        raise IOError, "closed" unless @handles
        handle = self.class.watch(query, &block)
        @handles.reject!(&:stopped?)
        @handles << handle
        handle
      end
    end

    def close
      handles = @lock.synchronize do
        current = @handles
        @handles = nil
        current
      end
      handles&.each(&:stop)
    end

    def self.watch(query, &block)
      decoder = Decoder.new
      handle = Core::Registry.start(query, policy: nil, context: nil, keys: [], alive: -> { true }) do |frame, &claim|
        event = decoder.decode(frame)
        next :stale unless claim.call
        block.call(event)
        true
      end
      raise IOError, "subscription unavailable" unless handle
      Watch.new(handle)
    end

    class Decoder
      INTEGER = PG::TextDecoder::Integer.new
      FLOAT = PG::TextDecoder::Float.new
      TYPES = { 16 => PG::TextDecoder::Boolean.new, 20 => INTEGER, 21 => INTEGER, 23 => INTEGER,
               700 => FLOAT, 701 => FLOAT, 1082 => PG::TextDecoder::Date.new,
               1114 => PG::TextDecoder::TimestampUtc.new, 1184 => PG::TextDecoder::TimestampWithTimeZone.new }.freeze

      def decode(frame)
        case frame["type"]
        when "snapshot"
          @types = frame.fetch("cols").map { |_, oid| TYPES[oid] }
          frame.merge("rows" => frame.fetch("rows").map { |row| decode_row(row) })
        when "delta"
          edits = frame.fetch("edits").map do |edit|
            edit.first == "a" ? [ "a", edit[1], decode_row(edit[2]) ] : edit
          end
          frame.merge("edits" => edits)
        else frame
        end
      end

      def decode_row(row)
        row.each_with_index.map { |text, i| text && @types[i] ? @types[i].decode(text) : text }
      end
    end
  end
end
