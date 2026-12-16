require "timeout"

module Kyber
  module Core
    # One local subscription. The reader holds its gate for state transitions,
    # never while running application policy or delivery callbacks.
    class Attempt
      attr_reader :query, :policy, :keys, :emit, :generation
      attr_accessor :id, :result, :window, :rows, :terminal, :checking, :sending, :bad_wholes,
                    :granted, :stopped, :first_by, :whole_by, :check_by, :send_by

      def initialize(query, policy, context, keys, alive, emit, now)
        @query = query
        @policy = policy
        @context = context
        @keys = keys
        @alive = alive
        @emit = emit
        @window = Window.new
        @generation = 0
        @bad_wholes = 0
        @first_by = now + query.limits[:first_timeout]
        @check_by = now + query.limits[:operation_timeout]
      end

      def active? = !stopped && !terminal
      def authorized? = active? && granted
      def current?(expected) = authorized? && generation == expected
      def releasable? = stopped && !id && !checking && !sending

      def invalidate(now)
        @generation += 1
        @granted = false
        @rows = nil
        @whole_by ||= now + query.limits[:first_timeout]
        @check_by = now + query.limits[:operation_timeout]
      end

      def terminate(frame)
        return unless active?
        @terminal = frame
        @rows = @granted = nil
      end

      def expire(now)
        @stopped = true if send_by && now >= send_by
        terminate(Reader::ERROR) if first_by && now >= first_by
        terminate(Reader::ERROR) if check_by && now >= check_by
        terminate(Reader::ERROR) if whole_by && now >= whole_by
      end

      def live?
        @alive.call
      rescue StandardError
        false
      end

      def execute(checking: false, &block)
        executor = query.executor
        executor ? executor.call(checking, &block) : block.call
      end

      def allowed?
        return true unless policy
        Timeout.timeout(query.limits[:operation_timeout]) do
          execute(checking: true) { policy.ready?.equal?(true) && policy.call(**@context).equal?(true) }
        end
      rescue StandardError
        false
      end

      def release
        @stopped = true
        @query = @policy = @context = @keys = @alive = @emit = nil
        @window = @rows = @result = nil
      end
    end
  end
end
