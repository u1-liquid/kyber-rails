require "pg"

class ScriptedPG
  Reply = Struct.new(:rows) do
    def check = self
    def to_a = rows
    def clear; end
  end

  attr_reader :socket_io, :commands, :reads, :starts, :stops, :after_values, :owners, :progress
  attr_accessor :pause_start, :session, :lease, :fail_stop, :draining
  attr_reader :finished
  attr_accessor :epoch

  def initialize
    @socket_io, @writer = IO.pipe
    @write_lock = Mutex.new
    @progress = Queue.new
    @drained = Queue.new
    @finished = Queue.new
    @commands, @owners, @after_values = [], [], []
    @reads, @starts, @stops, @events = Queue.new, Queue.new, Queue.new, Queue.new
    @notices = []
    @session = { "db" => "test", "login" => "reader", "path" => "public", "zone" => "UTC", "style" => "ISO, MDY" }
    @lease = 4
    @epoch = 81
    @id = 6
  end

  def host = "test"
  def port = 5432
  def connect_poll = PG::PGRES_POLLING_OK
  def setnonblocking(value) = value
  def flush = true
  def is_busy = @busy
  def notifies
    notice = @notices.shift
    @drained << true if !notice && @delivered
    @delivered = !notice.nil?
    notice
  end

  attr_reader :drained
  def closed? = @socket_io.closed?

  def finish
    @write_lock.synchronize do
      @writer.close
      @socket_io.close
      @finished << true
    end
  end

  def send_query_params(sql, binds)
    raise "overlap" if @active
    @active = @busy = true
    @owners << Thread.current
    @commands << [ sql, binds ]
    case sql
    when /current_database\(\)/
      reply([ session ])
    when /pg_has_role/
      reply([ { "rolname" => "reader" } ])
    when /LISTEN/
      reply([])
    when /kyber\.subscribe\(/
      @id += 1
      @starts << @id
      @progress << @id
      registered(@id) unless pause_start
    when /kyber\.unsubscribe\(/
      @stops << binds.first
      raise PG::Error if fail_stop
      reply([ { "unsubscribe" => "" } ])
    when /kyber\.next\(/
      @after_values << binds[1]
      @reads << binds
      @progress << :next
      reply if draining
    else
      raise "unexpected SQL"
    end
  end

  def registered(id)
    reply([ { "id" => id.to_s, "epoch" => epoch.to_s, "lease" => lease.to_s } ])
  end

  def notify(key)
    signal({ relname: "kyber_rails_acl_v1", extra: key })
  end

  def reply(rows = [])
    signal(Reply.new(rows))
  end

  def signal(event)
    @write_lock.synchronize do
      @events << event
      @writer.write(".")
    end
  end

  def consume_input
    while @socket_io.read_nonblock(1, exception: false) == "."
      event = @events.pop
      if event.is_a?(Hash)
        @notices << event
      else
        @response = event
        @busy = false
      end
    end
  end

  def get_result
    result = @response
    @response = nil
    @active = false unless result
    result
  end
end
