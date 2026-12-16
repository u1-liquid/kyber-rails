require "json"

module Kyber
  module Core
    class Publication
      MAX_RAW = 16 << 20
      MAX_ID = (1 << 63) - 1

      class UniqueObject < Hash
        def []=(key, value)
          raise ProtocolError if key?(key)
          super
        end
      end
      private_constant :UniqueObject

      def initialize(clock: -> { Process.clock_gettime(Process::CLOCK_MONOTONIC) }, bytes: MAX_RAW, timeout: 5)
        @max_bytes = bytes
        @timeout = timeout
        @clock = clock
        clear
      end

      def check_deadline!
        return unless @deadline && @clock.call >= @deadline
        clear
        raise ProtocolError
      end

      def accept(seq, sub, body)
        @deadline ||= @clock.call + @timeout
        check_deadline!
        raise ProtocolError unless seq.is_a?(Integer) && seq.between?(@last_seq + 1, MAX_ID)
        raise ProtocolError unless sub.is_a?(Integer) && (sub == -2 || sub.between?(1, MAX_ID))
        raise ProtocolError unless body.is_a?(String)
        data = JSON.parse(body, object_class: UniqueObject, allow_duplicate_key: false, freeze: true)
        raise ProtocolError unless data.is_a?(Hash) && [ true, false ].include?(data.fetch("continues", false))
        if data["continues"]
          @bytes += body.bytesize
          raise ProtocolError if @bytes > @max_bytes
        end

        if sub == -2
          expand(data)
        else
          raise ProtocolError if data.key?("same")
          @donors[seq] = data if (data.key?("rows") || data.key?("edits")) && !data.key?("warning") && !data.key?("error")
          @records << [ sub, data ]
        end
        @last_seq = seq
        check_deadline!
        return if data["continues"]
        @records.tap { clear }
      rescue JSON::ParserError, ProtocolError
        clear
        raise ProtocolError, cause: nil
      end

      def clear
        @records = []
        @donors = {}
        @last_seq = @bytes = 0
        @deadline = nil
      end

      private

      def expand(data)
        same = data["same"]
        raise ProtocolError unless same.is_a?(String) && !same.empty? && (data.keys - %w[same continues]).empty?
        same.split(";", -1).each do |run|
          source, *pairs = run.split(/ /, -1)
          donor = @donors[number(source)]
          raise ProtocolError unless donor && !pairs.empty?
          template = donor.except("continues")
          pairs.each do |pair|
            target, _, n = pair.partition(":")
            @records << [ number(target), template.merge("n" => number(n)) ]
          end
        end
        @records.last.last["continues"] = true if data["continues"]
      end

      def number(token)
        raise ProtocolError unless /\A[1-9][0-9]{0,18}\z/.match?(token) && token.to_i <= MAX_ID
        token.to_i
      end
    end
  end
end
