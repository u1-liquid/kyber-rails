module Kyber
  module Rails
    module Channel
      def self.included(base)
        base.before_unsubscribe :stop_kyber, prepend: true
      end

      private

      def stream_from_query(relation, policy: nil, context: nil)
        raise InvalidQuery if @kyber_armed || subscription_confirmation_sent? || subscription_rejected? || unsubscribed?
        @kyber_armed = true
        query = Query.compile(relation)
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
        @kyber_pending = [query, {policy: policy, context: frozen_context, keys: keys, alive: method(:kyber_live?)}]
        nil
      rescue StandardError
        @kyber_pending = nil
        reject
        nil
      end

      def transmit_subscription_confirmation
        super
        return unless @kyber_pending && subscription_confirmation_sent?
        handle = (@kyber_gate ||= Mutex.new).synchronize do
          return unless @kyber_pending && kyber_live?
          query, options = @kyber_pending
          @kyber_pending = nil
          @kyber_handle = Registry.start(query, **options, &method(:write_kyber))
        end
        write_kyber(Reader::ERROR) unless handle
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
          return false if frame == Reader::ERROR || frame == Reader::RESET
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
          @kyber_handle&.stop
          @kyber_handle = nil
        end
      end
    end
  end
end
