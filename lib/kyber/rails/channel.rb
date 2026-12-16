require "timeout"

module Kyber
  module Rails
    module Channel
      def self.included(base)
        base.before_unsubscribe :stop_kyber, prepend: true
      end

      private

      def stream_from_query(relation, stream: "default", settings: {}, role: nil, **authorization)
        raise InvalidQuery if subscription_confirmation_sent? || subscription_rejected? || unsubscribed?
        @kyber_pending ||= {}
        raise InvalidQuery unless stream.is_a?(String) && !stream.empty? && !@kyber_pending.key?(stream)
        query = Query.compile(relation, settings: settings, role: role)
        options = if authorization.empty?
          {policy: nil, context: nil, keys: []}
        else
          Timeout.timeout(query.limits[:operation_timeout]) do
            query.executor.call(true) { kyber_access(**authorization) }
          end
        end
        @kyber_pending[-stream] = [query, options.merge(alive: method(:kyber_live?))]
        nil
      rescue StandardError
        @kyber_pending = nil
        reject
        nil
      end

      def kyber_access(policy:, context:)
        raise InvalidQuery unless context.instance_of?(Hash) && !context.empty?
        frozen_context = context.to_h do |key, value|
          raise InvalidQuery unless key.is_a?(Symbol)
          case value
          when String then [key, value.dup.freeze]
          when Integer, Symbol, true, false then [key, value]
          else raise InvalidQuery
          end
        end.freeze
        keys = policy.keys(**frozen_context)
        raise InvalidQuery unless keys.is_a?(Array) && !keys.empty?
        keys = keys.map do |key|
          raise InvalidQuery unless key.is_a?(String) && /\A[0-9a-f]{64}\z/.match?(key)
          key.dup.freeze
        end.uniq.freeze
        raise InvalidQuery unless policy.ready?.equal?(true) && policy.call(**frozen_context).equal?(true)
        {policy: policy, context: frozen_context, keys: keys}
      end

      def transmit_subscription_confirmation
        super
        return unless @kyber_pending && subscription_confirmation_sent?
        (@kyber_gate ||= Mutex.new).synchronize do
          return unless @kyber_pending && kyber_live?
          pending = @kyber_pending
          @kyber_pending = nil
          @kyber_handles = []
          pending.each do |stream, (query, options)|
            handle = Registry.start(query, **options) do |frame, &claim|
              frame = Reader::ERROR if frame["type"] == "error"
              write_kyber(frame.merge("stream" => stream), &claim)
            end
            raise InvalidQuery unless handle
            @kyber_handles << handle
          end
        rescue StandardError
          @kyber_handles.each(&:stop)
          @kyber_handles.clear
          pending.each_key { |stream| write_kyber(Reader::ERROR.merge("stream" => stream)) }
        end
      end

      def kyber_live?
        !unsubscribed? && !subscription_rejected? && connection.__send__(:websocket).alive? &&
          connection.subscriptions.__send__(:subscriptions)[identifier].equal?(self)
      rescue StandardError
        false
      end

      def write_kyber(frame)
        return false unless kyber_live?
        envelope = {identifier: identifier, message: frame}
        if ActiveSupport::JSON.encode(envelope).bytesize > Result::MAX_BYTES
          return false if %w[error reset].include?(frame["type"])
          return :oversized
        end
        return false unless kyber_live?
        return :stale if block_given? && !yield
        written = connection.transmit(envelope)
        return written unless written == false
        close_kyber_transport
      rescue StandardError
        close_kyber_transport
      end

      def close_kyber_transport
        connection.close if kyber_live?
        false
      rescue StandardError
        false
      end

      def stop_kyber
        (@kyber_gate ||= Mutex.new).synchronize do
          @kyber_pending = nil
          @kyber_handles&.each(&:stop)
          @kyber_handles = nil
        end
      end
    end
  end
end
