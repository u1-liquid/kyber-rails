module Kyber
  module Rails
    class Registry
      LOCK = Mutex.new

      class << self
        def current
          LOCK.synchronize do
            if @pid != Process.pid
              @registry = new
              @pid = Process.pid
              owner = @pid
              at_exit { shutdown if Process.pid == owner }
            end
            @registry
          end
        end

        def start(...) = current.start(...)
        def size = current.size
        def shutdown = current.shutdown
      end

      def initialize(connector: PG::Connection.method(:connect_start), clock: -> { Process.clock_gettime(Process::CLOCK_MONOTONIC) })
        @connector, @clock = connector, clock
        @readers = {}
        @lock = Mutex.new
      end

      def start(query, policy:, context:, keys:, alive:, &emit)
        @lock.synchronize do
          return if @shutdown
          @readers.delete_if { |_, r| !r.thread&.alive? }
          return if @readers.values.sum(&:size) >= [64, query.limits[:watches]].min
          key = [query.connection_parameters, query.pool, query.limits]
          previous = @readers[key]
          loop do
            reader = @readers[key] ||= Reader.new(query.connection_parameters, @connector, @clock, previous&.thread, query.limits)
            handle = reader.reserve(query, policy, context, keys, alive, emit)
            return handle unless handle == :retiring
            previous = @readers.delete(key)
          end
        end
      end

      def size = @lock.synchronize { @readers.values.sum(&:size) }

      def shutdown
        readers = @lock.synchronize do
          @shutdown = true
          @readers.values
        end
        readers.each(&:shutdown)
        @lock.synchronize do
          @readers.clear
          @shutdown = false
        end
      end
    end

    class Reader
      class Attempt
        attr_reader :query, :policy, :context, :keys, :alive, :emit, :generation
        attr_accessor :id, :result, :window, :rows, :terminal, :checking, :sending, :bad_wholes,
                      :granted, :stopped, :first_by, :whole_by, :check_by, :send_by

        def initialize(query, policy, context, keys, alive, emit, now)
          @query, @policy, @context, @keys, @alive, @emit = query, policy, context, keys, alive, emit
          @window = Window.new
          @generation = 0
          @bad_wholes = 0
          @first_by = now + query.limits[:first_timeout]
          @check_by = now + query.limits[:operation_timeout]
        end

        def active? = !stopped && !terminal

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

        def live?
          !!alive.call
        rescue StandardError
          false
        end

        def release
          @stopped = true
          @query = @policy = @context = @keys = @alive = @emit = nil
          @window = @rows = @result = nil
        end
      end

      class Handle
        def initialize(reader, attempt)
          @reader, @attempt = reader, attempt
        end

        def stop = @reader.stop(@attempt)
        def join_if_idle = @reader.join_if_idle
        def stopped? = @attempt.stopped
      end

      attr_reader :thread

      def join_if_idle
        join = @gate.synchronize do
          next if @workers.include?(Thread.current) || @attempts.any? { |a| !a.stopped }
          @retiring = true
          @thread
        end
        join&.join
      end

      def reserve(query, policy, context, keys, alive, emit)
        @gate.synchronize do
          return :retiring if @closing || @retiring
          return if @attempts.size >= 64 || query.connection_parameters != @params
          attempt = Attempt.new(query, policy, context, keys, alive, emit, now)
          @attempts << attempt
          keys.each { |key| (@index[key] ||= []) << attempt }
          @thread ||= Thread.new { run }
          wake
          Handle.new(self, attempt)
        rescue ThreadError
          forget(attempt)
          @closing = true
          @thread = @predecessor
          @read.close
          @write.close
          nil
        end
      end

      def size = @gate.synchronize { @attempts.size }

      def stop(attempt)
        @gate.synchronize do
          return if attempt.stopped
          attempt.stopped = true
          attempt.rows = nil
          wake
        end
      end

      def shutdown
        @gate.synchronize do
          @attempts.each { |attempt| attempt.stopped = true }
          wake
        end
        @thread&.join
      end

      private

      def forget(attempt)
        @attempts.delete(attempt)
        attempt.keys.each do |key|
          @index[key].delete(attempt)
          @index.delete(key) if @index[key].empty?
        end
        attempt.release
      end

      def execute(attempt, checking = false, &block)
        executor = attempt.query.executor
        executor ? executor.call(checking, &block) : block.call
      end

      def check(attempt)
        generation = @gate.synchronize do
          attempt.generation if attempt.active? && attempt.check_by && now < attempt.check_by
        end
        allowed = false
        if generation && !attempt.policy
          allowed = true
        elsif generation
          allowed = Timeout.timeout(attempt.query.limits[:operation_timeout]) do
            execute(attempt, true) do
              attempt.policy.ready?.equal?(true) && attempt.policy.call(**attempt.context).equal?(true)
            end
          end
        end
      rescue StandardError
        allowed = false
      ensure
        @gate.synchronize do
          attempt.checking = false
          if attempt.active? && generation == attempt.generation
            if allowed && now < attempt.check_by
              attempt.granted = true
              attempt.check_by = nil
            else
              attempt.terminate(ERROR)
            end
          end
          wake
        end
      end

      def schedule_send(attempt)
        return if attempt.stopped || attempt.sending || !(attempt.terminal || attempt.rows)
        attempt.sending = true
        @sends << attempt
      end

      def deliver(attempt)
        execute(attempt) do
          live = attempt.live?
          rows, generation, candidate = @gate.synchronize do
            attempt.stopped = true unless live
            return if attempt.stopped
            snapshot = [attempt.rows, attempt.generation, attempt.window.dup]
            attempt.rows = nil
            snapshot
          end
          frame = candidate.accept(rows) if rows
          oversized = frame && JSON.generate(frame).bytesize > attempt.query.limits[:bytes]
          live = attempt.live?
          terminal = @gate.synchronize do
            attempt.stopped = true unless live
            return if attempt.stopped
            if generation == attempt.generation && oversized
              attempt.terminate(ERROR)
            end
            attempt.terminate(ERROR) if attempt.first_by && now >= attempt.first_by
            unless attempt.terminal
              return unless frame && attempt.granted && generation == attempt.generation
            end
            attempt.send_by = now + attempt.query.limits[:operation_timeout]
            attempt.terminal
          end
          outcome = attempt.emit.call(terminal || frame) do
            @gate.synchronize do
              attempt.terminate(ERROR) if attempt.first_by && now >= attempt.first_by
              !attempt.stopped && (terminal || (attempt.active? && attempt.granted && generation == attempt.generation))
            end
          end
          return if outcome == :stale
          @gate.synchronize do
            if outcome == :oversized
              attempt.terminate(ERROR) if generation == attempt.generation
            elsif terminal || outcome == false
              attempt.stopped = true
            else
              attempt.window = candidate
              attempt.first_by = nil
            end
          end
        end
      rescue StandardError
        @gate.synchronize { attempt.stopped = true }
      ensure
        @gate.synchronize do
          attempt.send_by = nil
          attempt.sending = false
          schedule_send(attempt)
          finish_sends if @closing
          wake
        end
      end
    end
  end
end
