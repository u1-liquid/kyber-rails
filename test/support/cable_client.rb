require "websocket/driver"
require "socket"

class CableClient
  attr_reader :url, :identifier, :rows, :room_id, :protocol
  attr_reader :message_bytes, :streams

  def initialize(port, session)
    @url = "ws://127.0.0.1:#{port}/cable"
    @socket = TCPSocket.new("127.0.0.1", port)
    @inbox = []
    @driver = WebSocket::Driver.client(self, protocols: [ "actioncable-v1-json" ])
    @driver.set_header("Origin", "http://127.0.0.1:#{port}")
    @driver.set_header("Cookie", "session=#{session}")
    @driver.on(:open) { @protocol = @driver.protocol }
    @driver.on(:error) { |event| raise event.message }
    @driver.on(:message) do |event|
      frame = JSON.parse(event.data)
      @message_bytes = event.data.bytesize if frame["identifier"] && frame["message"]
      @inbox << frame unless frame["type"] == "ping"
    end
    @driver.start
  rescue Exception
    close
    raise
  end

  def write(data) = @socket.write(data)
  def close
    @socket&.close
    clear_attempt
  end

  def subscribe(room_id:, nonce: SecureRandom.hex, channel: "MessagesChannel")
    @retries = 0 unless @pending
    @pending = false
    @room_id = room_id
    @identifier = JSON.generate(channel: channel, room_id: room_id.to_s, nonce: nonce)
    @channel = channel
    @streams = {}
    @rows = nil
    @driver.text(JSON.generate(command: "subscribe", identifier: identifier))
    identifier
  end

  def unsubscribe(target = identifier)
    @driver.text(JSON.generate(command: "unsubscribe", identifier: target))
  end

  def stop
    unsubscribe if identifier
    clear_attempt
  end

  def clear_attempt
    @streams = {}
    @identifier = @rows = nil
    @pending = false
    nil
  end

  def retry_subscription
    subscribe(room_id: room_id, channel: @channel) if @pending
  end

  # The caller schedules retry_subscription after the returned delay, in seconds.
  def consume(envelope)
    return unless identifier && envelope["identifier"] == identifier
    return clear_attempt if envelope["type"] == "reject_subscription"
    return if envelope["type"] == "confirm_subscription"
    frame = envelope.fetch("message")
    return stop if frame["type"] == "error"
    apply(frame)
    nil
  rescue RuntimeError, KeyError, TypeError, NoMethodError, ArgumentError
    stop
    delay = [ 0.25, 1 ][@retries]
    if delay
      @pending = true
      @retries += 1
    end
    delay
  end

  def receive(deadline, &heartbeat)
    while @inbox.empty?
      left = deadline - Process.clock_gettime(Process::CLOCK_MONOTONIC)
      return unless IO.select([ @socket ], nil, nil, [ left, 0 ].max)
      @driver.parse(@socket.readpartial(65_536))
      heartbeat.call if heartbeat && @inbox.empty?
    end
    @inbox.shift
  end

  def apply(frame)
    stream = frame.fetch("stream")
    raise "invalid stream" unless stream.is_a?(String) && !stream.empty?
    previous = @streams[stream]
    raise "revision gap" unless frame.fetch("rev").eql?(previous ? previous[:rev] + 1 : 0)
    case frame.fetch("type")
    when "snapshot"
      cols = frame.fetch("cols")
      raise "columns" unless cols.is_a?(Array) && cols.all? { |col| col in [ String, Integer ] }
      rows = frame.fetch("rows")
    when "delta"
      cols = previous.fetch(:cols)
      rows = previous.fetch(:rows).dup
      frame.fetch("edits").each do |edit|
        case edit
        in [ "r", Integer => i ] if i.between?(0, rows.size - 1) then rows.delete_at(i)
        in [ "a", Integer => i, row ] if i.between?(0, rows.size) then rows.insert(i, row)
        in [ "m", Integer => i, Integer => j ] if [ i, j ].all? { |k| k.between?(0, rows.size - 1) }
          rows.insert(j, rows.delete_at(i))
        else raise "invalid edit"
        end
      end
    else raise "reset"
    end
    raise "rows" unless rows.is_a?(Array) && rows.all? do |row|
      row.is_a?(Array) && row.size == cols.size && row.all? { |cell| cell.nil? || cell.is_a?(String) }
    end
    if @channel == "MessagesChannel"
      raise "projection" unless stream == "default" && cols.map(&:first) == %w[id body created_at] && rows.size <= 50
      raise "invalid ids" unless rows.map(&:first).all?(String) && rows.uniq(&:first).size == rows.size
    end
    @retries = 0 if frame["type"] == "snapshot"
    @streams[stream] = { cols: cols, rows: rows, rev: frame.fetch("rev") }
    @rows = rows.map { |row| cols.map(&:first).zip(row).to_h } if stream == "default"
  end
end
