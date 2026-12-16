require "pg"
require "securerandom"
require_relative "attempt"

module Kyber
  module Core
    class Reader
      ERROR = { "type" => "error", "code" => "unavailable" }.freeze
      RESET = { "type" => "reset" }.freeze
      SESSION = <<~SQL.freeze
        SELECT current_database() AS db, current_user AS login,
               current_setting('search_path') AS path, current_setting('TimeZone') AS zone,
               current_setting('DateStyle') AS style
        WHERE current_user=session_user AND NOT pg_is_in_recovery() AND NOT current_setting('transaction_read_only')::boolean
          AND current_setting('server_encoding')='UTF8' AND current_setting('client_encoding')='UTF8'
      SQL
      ACCESS = <<~SQL.freeze
        SELECT r.rolname FROM pg_catalog.pg_roles r WHERE r.rolname=coalesce($1,current_user)
          AND pg_catalog.pg_has_role(current_user,r.oid,'SET') AND NOT EXISTS (
            SELECT FROM pg_catalog.unnest($2::text[]) s WHERE NOT EXISTS (
              SELECT FROM pg_catalog.pg_namespace n WHERE n.nspname=s AND pg_catalog.has_schema_privilege(r.oid,n.oid,'USAGE')))
      SQL
      SUBSCRIBE = <<~SQL.freeze
        SELECT id, epoch, lease FROM kyber.subscribe($1::bigint, $2::text, $3::text[],
          $4::text[], pg_catalog.quote_ident($5::text)::regrole)
      SQL
      NEXT_PAGE = "SELECT seq, sub, body FROM kyber.next($1::bigint, $2::bigint, $3::integer, $4::bigint)"
      UNSUBSCRIBE = "SELECT kyber.unsubscribe($1::bigint)"
      class Deadline < StandardError; end
      class Unavailable < StandardError; end
      class Transient < StandardError; end

      # The reader gate serializes enqueue, cancellation and worker handoff.
      # Hash insertion order gives FIFO without leaving cancelled entries behind.
      class Pending
        def initialize(gate)
          @gate = gate
          @ready = ConditionVariable.new
          @entries = {}
        end

        def size = @entries.size
        def delete(attempt) = @entries.delete(attempt)

        def <<(attempt)
          raise ClosedQueueError if @closed
          @entries[attempt] = true
          @ready.signal
        end

        def pop
          @gate.synchronize do
            @ready.wait(@gate) while @entries.empty? && !@closed
            @entries.shift&.first
          end
        end

        def close
          @closed = true
          @ready.broadcast
        end
      end
      private_constant :Pending

      class Handle
        def initialize(reader, attempt)
          @reader = reader
          @attempt = attempt
        end

        def stop = @reader.stop(@attempt)
        def join_if_idle = @reader.join_if_idle
        def stopped? = @attempt.stopped
      end

      attr_reader :thread

      def initialize(params, connector, clock, predecessor, limits)
        @limits = limits
        @params = params
        @connector = connector
        @clock = clock
        @predecessor = predecessor
        @gate = Mutex.new
        @read, @write = IO.pipe
        @checks = Pending.new(@gate)
        @sends = Pending.new(@gate)
        @attempts = []
        @workers = []
        @retired = []
        @index = {}
        @registered = {}
        @publication = Publication.new(clock: clock, bytes: limits[:publication_bytes], timeout: limits[:publication_timeout])
        @channel = SecureRandom.random_number((1 << 63) - 1) + 1
        @after = 0
      end

      def reserve(query, policy, context, keys, alive, emit)
        @gate.synchronize do
          return :retiring if @closing || @retiring
          return if query.connection_parameters != @params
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
          cancel(attempt)
          finish_sends if @closing
          wake
        end
      end

      def join_if_idle
        @gate.synchronize do
          return if @workers.include?(Thread.current) || !@attempts.all?(&:stopped)
          @retiring = true
        end
        @thread&.join
      end

      def shutdown
        @gate.synchronize do
          @attempts.each { |attempt| cancel(attempt) }
          finish_sends if @closing
          wake
        end
        @thread&.join
      end

      private

      def cancel(attempt)
        attempt.stopped = true
        attempt.rows = nil
        # Once dequeued, only the running worker can release its reservation.
        attempt.checking = false if @checks.delete(attempt)
        attempt.sending = false if @sends.delete(attempt)
      end

      def forget(attempt)
        @attempts.delete(attempt)
        attempt.keys.each do |key|
          @index[key].delete(attempt)
          @index.delete(key) if @index[key].empty?
        end
        attempt.release
      end

      def run
        @predecessor&.join
        @predecessor = nil
        2.times do
          @workers << Thread.new do
            while (attempt = @sends.pop)
              deliver(attempt)
            end
          end
          @workers << Thread.new do
            while (attempt = @checks.pop)
              check(attempt)
            end
          end
        end
        run_session
      rescue ThreadError
        fail_group(ERROR)
        if @workers.empty?
          @gate.synchronize { @sends.close }
          while (attempt = @sends.pop)
            deliver(attempt)
          end
        end
      rescue Deadline, Unavailable
        fail_group(ERROR)
      rescue StandardError
        fail_group(@listening ? RESET : ERROR)
      ensure
        close
      end

      def run_session
        connect
        command("LISTEN kyber_rails_acl_v1")
        @listening = true
        loop do
          drain
          probe
          @publication.check_deadline!
          retire
          break if idle?
          8.times do
            drain
            job = prepare
            break unless job
            subscribe(*job)
          end
          retire
          if @registered.empty?
            wait_io(now + 1, idle: true) unless idle?
          else
            probe
            next unless readable?
            page = command(NEXT_PAGE, [ @channel, @after, work_pending? ? 0 : 1000, @epoch ])
            probe
            consume(page)
          end
        end
      rescue PG::ConnectionBad, PG::UnableToSend, Transient
        # A missing reply can leave an unknown registration. Never renew that channel.
        raise if @registration_pending || @unsubscribe_pending
        fence
        @retries = @retries.to_i + 1
        raise if @retries > 3 || @closing
        @usable = @listening = false
        @pg&.finish unless @pg&.finished?
        retry
      end

      def fence(epoch: @epoch, lease: @lease)
        @gate.synchronize do
          @attempts.each { |attempt| attempt.invalidate(now) if attempt.active? }
          if epoch != @epoch
            @registered.each_value { |attempt| attempt.id = attempt.result = nil }
            @registered.clear
            @retired.clear
            @after = 0
          end
        end
        @epoch = epoch
        @lease = lease
        @publication.clear
      end

      def now = @clock.call

      def wake
        @write.write_nonblock(".", exception: false) unless @write.closed?
      end

      def connect
        deadline = now + @limits[:operation_timeout]
        @pg = @connector.call(@params)
        loop do
          case @pg.connect_poll
          when PG::PGRES_POLLING_OK then break
          when PG::PGRES_POLLING_READING then wait_io(deadline, connecting: true)
          when PG::PGRES_POLLING_WRITING then wait_io(deadline, connecting: true, writing: true)
          else raise Unavailable
          end
        end
        @pg.setnonblocking(true)
        @usable = true
        raise Unavailable unless @pg.host == @params[:host] && @pg.port.to_s == @params[:port]
        sessions = command(SESSION)
        raise Unavailable unless sessions.one?
        session = sessions.first
        raise Unavailable unless session.fetch("db") == @params.fetch(:dbname)
        raise Unavailable unless session.fetch("login") == @params.fetch(:user)
        @defaults = { "search_path" => session.fetch("path"), "TimeZone" => session.fetch("zone"),
                     "DateStyle" => session.fetch("style") }
      end

      def wait_io(deadline, writing: false, connecting: false, idle: false)
        remaining = deadline - now
        raise Deadline unless remaining.positive?
        socket = @pg.socket_io
        ready = IO.select([ @read, socket ], writing ? [ socket ] : [], nil, [ remaining, 0.25 ].min)
        @read.read_nonblock(4096, exception: false) if ready && ready.first.include?(@read)
        unless connecting
          drain if ready && ready.first.include?(socket)
          expire unless @closing
          @publication.check_deadline! unless @closing || idle
        end
      end

      def command(sql, binds = [])
        deadline = now + @limits[:operation_timeout]
        @usable = false
        @pg.send_query_params(sql, binds)
        wait_io(deadline, writing: true) until @pg.flush
        rows = failure = nil
        loop do
          wait_io(deadline) while @pg.is_busy
          result = @pg.get_result
          break unless result
          begin
            begin
              result.check
            rescue PG::ServerError => error
              failure = [ error.result.error_field(PG::PG_DIAG_SQLSTATE), error.message ]
              next
            end
            raise ProtocolError if rows
            rows = result.to_a
          ensure
            result.clear
          end
        end
        raise ProtocolError unless rows || failure
        @usable = true
        drain
        if failure
          raise Transient if %w[57P01 08006].include?(failure.first)
          @registration_pending = false if sql == SUBSCRIBE
          raise Transient if failure.first == "53200"
          raise Unavailable unless sql == SUBSCRIBE
          return failure
        end
        rows
      end

      def drain
        @pg.consume_input
        while (notice = @pg.notifies)
          next if @closing
          key = notice[:extra]
          raise ProtocolError unless notice[:relname] == "kyber_rails_acl_v1" && (key == "*" || /\A[0-9a-f]{64}\z/.match?(key))
          @gate.synchronize do
            targets = key == "*" ? @attempts : @index.fetch(key, [])
            targets.each { |attempt| attempt.invalidate(now) if attempt.active? && attempt.policy }
          end
        end
      end

      def probe
        @gate.synchronize { @attempts.dup }.each { |attempt| stop(attempt) unless attempt.live? }
        expire
      end

      def expire
        @gate.synchronize do
          time = now
          @attempts.each do |attempt|
            expire_attempt(attempt, time)
            schedule_send(attempt)
          end
        end
      end

      def expire_attempt(attempt, time)
        return cancel(attempt) if attempt.send_by && time >= attempt.send_by
        attempt.terminate(ERROR) if attempt.first_by && time >= attempt.first_by
        attempt.terminate(ERROR) if attempt.check_by && time >= attempt.check_by
        attempt.terminate(ERROR) if attempt.whole_by && time >= attempt.whole_by
      end

      def prepare
        @gate.synchronize do
          @attempts.each do |attempt|
            next if attempt.id || !attempt.active?
            return [ attempt, attempt.generation ] if attempt.granted
            next if attempt.checking
            attempt.checking = true
            begin
              @checks << attempt
            rescue ClosedQueueError
              attempt.checking = false
              attempt.terminate(ERROR)
              schedule_send(attempt)
            end
          end
          nil
        end
      end

      def check(attempt)
        generation = @gate.synchronize do
          attempt.generation if attempt.active? && attempt.check_by && now < attempt.check_by
        end
        allowed = generation && attempt.allowed?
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

      def accessible?(values, role, encoder)
        return false unless values["TimeZone"] == "UTC" && values["DateStyle"] == "ISO, MDY"
        names = values.fetch("search_path").split(",", -1).map(&:strip)
        return false if names.empty? || names.any? { |name| !/\A[a-z_][a-z0-9_]*\z/.match?(name) }
        command(ACCESS, [ role, encoder.encode(names) ]).one?
      end

      def subscribe(attempt, generation)
        return stop(attempt) unless attempt.live?
        return unless @gate.synchronize { attempt.current?(generation) }
        query = attempt.query
        values = @defaults.merge(query.settings)
        encoder = PG::TextEncoder::Array.new
        unless accessible?(values, query.role, encoder)
          return @gate.synchronize { attempt.terminate(ERROR) }
        end
        return unless @gate.synchronize { attempt.current?(generation) }
        @registration_pending = true
        tuples = command(SUBSCRIBE, [ @channel, query.sql, query.params, encoder.encode(values.flatten), query.role ])
        if tuples.first.is_a?(String)
          return @gate.synchronize { attempt.terminate(ERROR.merge("code" => tuples.first, "error" => tuples.last)) }
        end
        raise ProtocolError unless tuples.one?
        id, epoch, lease = tuples.first.values_at("id", "epoch", "lease").map { |value| Integer(value, 10) }
        raise ProtocolError unless id.positive? && !@registered.key?(id) && !@retired.include?(id)
        @registration_pending = false
        raise ProtocolError unless epoch.positive? && lease.positive?
        if @epoch && epoch != @epoch
          fence(epoch: epoch, lease: lease)
        elsif @lease && lease > @lease
          fence(lease: lease)
        end
        @epoch = epoch
        @lease = [ @lease.to_i, lease ].max
        @registered[id] = attempt
        @gate.synchronize do
          attempt.id = id
          attempt.result = Result.new
          attempt.invalidate(now) if lease < @lease
          attempt.granted = false unless generation == attempt.generation
        end
      end

      def retire
        @registered.keys.each do |id|
          next if @gate.synchronize { @registered.fetch(id).authorized? }
          unsubscribe(id)
        end
        @gate.synchronize do
          @attempts.select(&:releasable?).each { |attempt| forget(attempt) }
        end
      end

      def unsubscribe(id)
        attempt = @registered.delete(id)
        @gate.synchronize { attempt.id = attempt.result = nil }
        @retired << id
        @retired.shift if @retired.length > 256
        @unsubscribe_pending = true
        command(UNSUBSCRIBE, [ id ])
        @unsubscribe_pending = false
      end

      def idle?
        @gate.synchronize { @closing = true if @attempts.empty? }
      end

      def readable?
        @gate.synchronize { @registered.each_value.any?(&:authorized?) }
      end

      def work_pending?
        @gate.synchronize { @attempts.any? { |attempt| attempt.authorized? && !attempt.id } }
      end

      def consume(page)
        page.each do |row|
          seq = Integer(row.fetch("seq"), 10)
          sub = Integer(row.fetch("sub"), 10)
          raw = row.fetch("body")
          if sub.zero? || seq.zero?
            raise ProtocolError unless sub.zero? && seq.zero?
            return if control(JSON.parse(raw, allow_duplicate_key: false))
            next
          end
          if sub == -1
            proof = JSON.parse(raw, allow_duplicate_key: false)
            raise ProtocolError unless proof["processed"] && proof["told"].is_a?(Integer)
            return fence(lease: proof["told"]) if proof["told"] > @lease
            next
          end
          raise ProtocolError if seq.negative?
          next if seq <= @after
          begin
            records = @publication.accept(seq, sub, raw)
          rescue ProtocolError
            raise unless sub == -2
            @after = seq
            return fence
          end
          publish(records) if records
          @after = seq
        end
      end

      def control(data)
        raise Unavailable if data["failed"]
        if data.key?("epoch") && !@epoch.eql?(data["epoch"])
          raise ProtocolError unless data["epoch"].is_a?(Integer) && data["epoch"].positive?
          fence(epoch: data["epoch"], lease: nil)
          return true
        end
        waiting = data["waiting"]
        return if !data.key?("expired") && (waiting == true || waiting.is_a?(Hash))
        raise ProtocolError unless data["expired"] == true && data["epoch"] == @epoch && data["told"].is_a?(Integer)
        return false if data["told"] <= @lease
        fence(lease: data["told"])
        true
      end

      def publish(records)
        staged = {}
        failed = {}
        records.each do |id, body|
          next if @retired.include?(id)
          attempt = @registered.fetch(id) { raise ProtocolError }
          next if failed.key?(attempt) || body.key?("warning")
          next unless @gate.synchronize { attempt.authorized? }
          if body.key?("error")
            failed[attempt] = ERROR.merge(body.slice("code", "error"))
            next
          end
          begin
            staged[attempt] = attempt.result.apply(body)
            attempt.bad_wholes = 0
            @retries = 0
          rescue ProtocolError
            attempt.bad_wholes += 1 if body.key?("rows")
            failed[attempt] = attempt.bad_wholes >= 3 ? ERROR : :repair
          end
        end
        drain
        @gate.synchronize do
          failed.each do |attempt, frame|
            next unless attempt.granted
            frame == :repair ? attempt.invalidate(now) : attempt.terminate(frame)
            schedule_send(attempt)
          end
          staged.each do |attempt, rows|
            next unless attempt.authorized?
            if attempt.whole_by && now >= attempt.whole_by
              attempt.terminate(ERROR)
            else
              attempt.whole_by = nil
              attempt.rows = rows
            end
            schedule_send(attempt)
          end
        end
      end

      # Only one queued or running send per attempt; newer rows replace pending ones.
      def schedule_send(attempt)
        return if attempt.stopped || attempt.sending
        return unless attempt.terminal || attempt.rows
        attempt.sending = true
        @sends << attempt
      end

      def deliver(attempt)
        attempt.execute do
          return stop(attempt) unless attempt.live?
          rows, generation, candidate = @gate.synchronize do
            return if attempt.stopped
            pending = attempt.rows
            attempt.rows = nil
            [ pending, attempt.generation, attempt.window.dup ]
          end
          frame = candidate.accept(rows) if rows
          return stop(attempt) unless attempt.live?
          terminal = @gate.synchronize do
            expire_attempt(attempt, now)
            return if attempt.stopped
            return unless attempt.terminal || (frame && attempt.current?(generation))
            attempt.send_by = now + @limits[:operation_timeout]
            attempt.terminal
          end
          # Decoding may race a revocation. Claim immediately before handing off.
          outcome = attempt.emit.call(terminal || frame) do
            @gate.synchronize do
              expire_attempt(attempt, now)
              !attempt.stopped && (terminal || attempt.current?(generation))
            end
          end
          return if outcome == :stale
          @gate.synchronize do
            if terminal || outcome == false
              cancel(attempt)
            else
              attempt.window = candidate
              attempt.first_by = nil
            end
          end
        end
      rescue StandardError
        stop(attempt)
      ensure
        @gate.synchronize do
          attempt.send_by = nil
          attempt.sending = false
          schedule_send(attempt)
          finish_sends if @closing
          wake
        end
      end

      def fail_group(frame)
        @gate.synchronize do
          @closing = true
          @attempts.each do |attempt|
            attempt.terminate(frame)
            schedule_send(attempt)
          end
        end
      end

      def finish_sends
        @sends.close unless @attempts.any?(&:sending)
      end

      def disconnect
        @registered.keys.each { |id| unsubscribe(id) } if @usable
      rescue StandardError
        # Leave uncertain registrations to expire rather than renewing the channel.
      ensure
        begin
          @pg&.finish
        rescue PG::Error, IOError
          # The connection may already be gone.
        end
      end

      def close
        @gate.synchronize { @checks.close }
        disconnect
        warn "kyber-rails: cleanup uncertain" if @registration_pending || @unsubscribe_pending || !@registered.empty?
      rescue IOError, SystemCallError
        # A closed stderr must not prevent worker cleanup.
      ensure
        @gate.synchronize { finish_sends }
        @workers.each(&:join)
        @gate.synchronize do
          @attempts.each(&:release)
          @attempts.clear
          @index.clear
          @registered.clear
          @retired.clear
          @pg = @publication = @params = nil
          @read.close
          @write.close
        end
      end
    end
  end
end
