require "json"

module Kyber
  module Rails
    class ProtocolError < StandardError; end
    class SizeError < ProtocolError; end

    class Result
      MAX_BYTES = 1 << 20

      def self.digest(rows)
        hashes = rows.map do |row|
          hash = 0xcbf29ce484222325
          row.each do |cell|
            length = cell ? cell.bytesize : 0xffffffff
            [[length].pack("V"), cell].compact.each do |part|
              part.each_byte { |byte| hash = ((hash ^ byte) * 0x100000001b3) & 0xffffffffffffffff }
            end
          end
          hash
        end
        format("%d:%016x:%016x:%016x", rows.length, hashes.reduce(0, :^), hashes.first || 0, hashes.last || 0)
      end

      def initialize(columns:, limit:)
        @columns = columns
        @names = columns.map(&:first)
        @id = @names.index("id")
        @limit = limit
      end

      def apply(body)
        raise ProtocolError unless body.is_a?(Hash)
        n = body["n"]
        raise ProtocolError unless n.is_a?(Integer) && n.positive?

        rows = if body.key?("edits")
          raise ProtocolError if body.key?("rows") || body.key?("cols") || !@rows || n != @n + 1
          apply_edits(body["edits"])
        else
          raise ProtocolError unless @columns.eql?(body["cols"]) && body["rows"].is_a?(Array)
          raise ProtocolError if body["rows"].length > @limit
          body["rows"].map { |row| checked_row(row) }
        end
        raise ProtocolError if rows.length > @limit || rows.uniq { |row| row[@id] }.length != rows.length
        raise SizeError if JSON.generate(rows).bytesize > MAX_BYTES
        raise ProtocolError unless self.class.digest(rows) == body["digest"]

        projected = rows.map { |row| @names.zip(row).to_h }
        @rows, @n = rows.freeze, n
        projected
      end

      private

      def checked_row(row)
        raise ProtocolError unless row.is_a?(Array) && row.size == @names.size
        row.each do |cell|
          next if cell.nil?
          raise ProtocolError unless cell.is_a?(String) && cell.encoding == Encoding::UTF_8 && cell.valid_encoding?
          raise SizeError if cell.bytesize > MAX_BYTES
        end
        id = row[@id]
        raise ProtocolError unless id && /\A(?:0|-?[1-9][0-9]{0,18})\z/.match?(id)
        bits = @columns[@id].last == 20 ? 64 : 32
        raise ProtocolError unless id.to_i.bit_length < bits
        row.map { |cell| cell && -cell }.freeze
      end

      def apply_edits(edits)
        raise ProtocolError unless edits.is_a?(Array)
        rows = @rows.dup
        edits.each do |op|
          case op
          in ["r", Integer => i] if i.between?(0, rows.size - 1)
            rows.delete_at(i)
          in ["a", Integer => i, row] if i.between?(0, rows.size)
            rows.insert(i, checked_row(row))
          in ["m", Integer => from, Integer => to] if from.between?(0, rows.size - 1) && to.between?(0, rows.size - 1)
            rows.insert(to, rows.delete_at(from))
          else
            raise ProtocolError
          end
        end
        rows
      end
    end
  end
end
