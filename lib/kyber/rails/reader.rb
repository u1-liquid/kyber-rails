require "pg"
require "securerandom"

module Kyber
  module Rails
    class Reader
      ERROR = {"type" => "error", "code" => "unavailable"}.freeze
      RESET = {"type" => "reset"}.freeze
      VERSION = <<~SQL.freeze
        SELECT extversion, kyber.version() AS version, current_database() AS db, current_user AS login,
               current_setting('search_path') AS path, current_setting('TimeZone') AS zone,
               current_setting('DateStyle') AS style FROM pg_catalog.pg_extension WHERE extname='kyber'
          AND current_user=session_user AND NOT pg_is_in_recovery() AND NOT current_setting('transaction_read_only')::boolean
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

      def initialize(params, connector, clock, predecessor = nil, limits = Client::DEFAULTS)
        @limits = limits
        @params, @connector, @clock, @predecessor = params, connector, clock, predecessor
        @gate = Mutex.new
        @read, @write = IO.pipe
        @checks, @sends = Queue.new, Queue.new
        @attempts, @workers, @retired = [], [], []
        @index, @registered = {}, {}
        @publication = Publication.new(clock: clock, bytes: limits[:publication_bytes], timeout: limits[:publication_timeout])
        @channel = SecureRandom.random_number((1 << 63) - 1) + 1
        @after = 0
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
          @sends.close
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

      private

      def run_session
        connect
        version = command(VERSION).first
        raise Unavailable unless version && version.values_at("extversion", "version") == %w[0.1.1 0.1.1]
        raise Unavailable unless version.values_at("db", "login") == @params.values_at(:dbname, :user) &&
          @pg.host == @params[:host] && @pg.port.to_s == @params[:port]
        @defaults = {"search_path" => version["path"], "TimeZone" => version["zone"], "DateStyle" => version["style"]}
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
            page = command(NEXT_PAGE, [@channel, @after, work_pending? ? 0 : 1000, @epoch])
            probe
            consume(page)
          end
        end
      rescue PG::ConnectionBad, PG::UnableToSend, Transient
        # A missing reply can leave an unknown registration. Never renew that channel.
        raise if @registration_pending || @unsubscribe_pending
        fence
        raise if (@retries = @retries.to_i + 1) > 3 || @closing
        @usable = @listening = false
        @pg&.finish unless @pg&.finished?
        retry
      end

      def fence(epoch: @epoch, lease: @lease)
        @gate.synchronize do
          @attempts.each { |a| a.invalidate(now) if a.active? }
          if epoch != @epoch
            @registered.each_value { |a| a.id = a.result = nil }
            @registered.clear
            @retired.clear
            @after = 0
          end
        end
        @epoch, @lease = epoch, lease
        @publication = Publication.new(clock: @clock, bytes: @limits[:publication_bytes], timeout: @limits[:publication_timeout])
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
      end

      def wait_io(deadline, writing: false, connecting: false, idle: false)
        remaining = deadline - now
        raise Deadline unless remaining.positive?
        socket = @pg.socket_io
        ready = IO.select([@read, socket], writing ? [socket] : [], nil, [remaining, 0.25].min)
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
              failure = [error.result.error_field(PG::PG_DIAG_SQLSTATE), error.message]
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
            targets.each { |a| a.invalidate(now) if a.active? && a.policy }
          end
        end
      end

      def probe
        @gate.synchronize { @attempts.dup }.each { |a| stop(a) unless a.live? }
        expire
      end

      def expire
        @gate.synchronize do
          time = now
          @attempts.each do |a|
            a.stopped = true if a.send_by && time >= a.send_by
            a.terminate(ERROR) if (a.first_by && time >= a.first_by) || (a.check_by && time >= a.check_by) ||
                                  (a.whole_by && time >= a.whole_by)
            schedule_send(a)
          end
        end
      end

      def prepare
        @gate.synchronize do
          @attempts.each do |a|
            next unless a.active? && !a.id
            return [a, a.generation] if a.granted
            next if a.checking
            a.checking = true
            begin
              @checks << a
            rescue ClosedQueueError
              a.checking = false
              a.terminate(ERROR)
              schedule_send(a)
            end
          end
          nil
        end
      end

      def subscribe(a, generation)
        return stop(a) unless a.live?
        return unless @gate.synchronize { a.active? && a.granted && a.generation == generation }
        values = @defaults.merge(a.query.settings)
        encoder = PG::TextEncoder::Array.new
        names = values.fetch("search_path").split(",", -1).map(&:strip)
        unless values["TimeZone"] == "UTC" && values["DateStyle"] == "ISO, MDY" && !names.empty? &&
            names.all? { |s| /\A[a-z_][a-z0-9_]*\z/.match?(s) } &&
            command(ACCESS, [a.query.role, encoder.encode(names)]).one?
          return @gate.synchronize { a.terminate(ERROR) }
        end
        return unless @gate.synchronize { a.active? && a.granted && a.generation == generation }
        @registration_pending = true
        tuples = command(SUBSCRIBE, [@channel, a.query.sql, a.query.params, encoder.encode(values.flatten), a.query.role])
        if tuples.first.is_a?(String)
          return @gate.synchronize { a.terminate(ERROR.merge("code" => tuples.first, "error" => tuples.last)) }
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
        @epoch, @lease = epoch, [@lease.to_i, lease].max
        @registered[id] = a
        @gate.synchronize do
          a.id = id
          a.result = Result.new(limit: @limits[:rows], bytes: @limits[:bytes])
          a.invalidate(now) if lease < @lease
          a.granted = false unless generation == a.generation
        end

      end

      def retire
        @registered.keys.each do |id|
          a = @registered.fetch(id)
          next if @gate.synchronize { a.active? && a.granted }
          unsubscribe(id)
        end
        @gate.synchronize do
          @attempts.dup.each { |a| forget(a) if a.stopped && !a.id && !a.checking && !a.sending }
        end
      end

      def unsubscribe(id)
        a = @registered.delete(id)
        @gate.synchronize { a.id = a.result = nil }
        @retired << id
        @retired.shift if @retired.length > 256
        @unsubscribe_pending = true
        command(UNSUBSCRIBE, [id])
        @unsubscribe_pending = false
      end

      def idle?
        @gate.synchronize { @closing = true if @attempts.empty? }
      end

      def readable?
        @gate.synchronize { @registered.values.any? { |a| a.active? && a.granted } }
      end

      def work_pending?
        @gate.synchronize { @attempts.any? { |a| a.active? && a.granted && !a.id } }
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
          a = @registered.fetch(id) { raise ProtocolError }
          next if failed.key?(a) || body.key?("warning")
          next unless @gate.synchronize { a.active? && a.granted }
          begin
            if body.key?("error")
              failed[a] = ERROR.merge(body.slice("code", "error"))
              next
            end
            raise SizeError if JSON.generate(body).bytesize > @limits[:bytes]
            staged[a] = a.result.apply(body)
            a.bad_wholes = 0
            @retries = 0
          rescue SizeError
            failed[a] = ERROR
          rescue ProtocolError
            a.bad_wholes += 1 if body.key?("rows")
            failed[a] = a.bad_wholes >= 3 ? ERROR : :repair
          end
        end
        drain
        @gate.synchronize do
          failed.each do |a, frame|
            next unless a.granted
            frame == :repair ? a.invalidate(now) : a.terminate(frame)
          end
          staged.each do |a, rows|
            next unless a.active? && a.granted
            if a.whole_by && now >= a.whole_by
              a.terminate(ERROR)
            else
              # An identical verified rebase needs no Cable handoff.
              a.whole_by = nil
              a.rows = rows
            end
          end
          (failed.keys | staged.keys).each { |a| schedule_send(a) }
        end
      end

      def fail_group(frame)
        @gate.synchronize do
          @closing = true
          @attempts.each { |a| a.terminate(frame) }
          @attempts.each { |a| schedule_send(a) }
        end
      end

      def finish_sends
        @sends.close unless @attempts.any?(&:sending)
      end

      def close
        @checks.close
        begin
          @registered.keys.each { |id| unsubscribe(id) } if @usable
        rescue StandardError
          @usable = false
        ensure
          begin
            @pg&.finish
          rescue PG::Error, IOError
            @usable = false
          end
          if @registration_pending || @unsubscribe_pending || !@registered.empty?
            begin
              warn "kyber-rails: cleanup uncertain"
            rescue IOError, SystemCallError
              # A closed stderr must not prevent worker cleanup.
            end
          end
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
end
