require_relative "kyber/rails/window"
require_relative "kyber/rails/result"
require_relative "kyber/rails/publication"
require_relative "kyber/rails/reader"
require_relative "kyber/rails/registry"

module Kyber
  Subscription = Data.define(:connection_parameters, :sql, :params, :settings, :role, :limits, :pool)

  class Client
    def initialize(connection:, limits: {})
      @connection = connection.transform_keys(&:to_sym).merge(application_name: "kyber-rails-reader")
        .transform_values { |v| -v.to_s }.freeze
      @limits = limits.dup.freeze
      @handles = []
      @lock = Mutex.new
    end

    def build(sql, params, settings, role, pool: nil)
      encoder = PG::TextEncoder::Array.new
      values = {"search_path" => "public", "TimeZone" => "UTC", "DateStyle" => "ISO, MDY"}.merge(settings)
      Subscription.new(@connection, -sql, encoder.encode(params).freeze, encoder.encode(values.flatten).freeze,
        role && -role, @limits, pool)
    end

    def subscribe(sql, params: [], settings: {}, role: nil, &block)
      raise ArgumentError unless block
      query = build(sql, params, settings, role)
      @lock.synchronize do
        raise IOError, "closed" unless @handles
        handle = self.class.watch(query, &block)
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
      handle = Rails::Registry.start(query, policy: nil, context: nil, keys: [], alive: -> { true }) do |frame, &claim|
        event = decoder.decode(frame)
        next :stale unless claim.call
        block.call(event)
        true
      end
      handle || raise(IOError, "subscription unavailable")
    end

    class Decoder
      INTEGER = PG::TextDecoder::Integer.new
      FLOAT = PG::TextDecoder::Float.new
      TYPES = {16 => PG::TextDecoder::Boolean.new, 20 => INTEGER, 21 => INTEGER, 23 => INTEGER,
               700 => FLOAT, 701 => FLOAT, 1082 => PG::TextDecoder::Date.new,
               1114 => PG::TextDecoder::TimestampUtc.new, 1184 => PG::TextDecoder::TimestampWithTimeZone.new}.freeze

      def decode(frame)
        case frame["type"]
        when "snapshot"
          @types = frame.fetch("cols").map { |_, oid| TYPES[oid] }
          frame.merge("rows" => frame.fetch("rows").map { |row| decode_row(row) })
        when "delta"
          edits = frame.fetch("edits").map do |edit|
            edit.first == "a" ? ["a", edit[1], decode_row(edit[2])] : edit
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
