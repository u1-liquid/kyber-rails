module Kyber
  module Core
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
        @connector = connector
        @clock = clock
        @readers = {}
        @lock = Mutex.new
      end

      def start(query, policy:, context:, keys:, alive:, &emit)
        @lock.synchronize do
          return if @shutdown
          @readers.delete_if { |_, reader| !reader.thread&.alive? }
          key = [ query.connection_parameters, query.pool, query.limits ]
          reader = @readers[key]
          if reader
            handle = reader.reserve(query, policy, context, keys, alive, emit)
            return handle unless handle == :retiring
          end

          # A replacement waits for its predecessor to release the connection.
          replacement = Reader.new(query.connection_parameters, @connector, @clock, reader&.thread, query.limits)
          @readers[key] = replacement
          replacement.reserve(query, policy, context, keys, alive, emit)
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
  end
end
