require "websocket/driver"
require "socket"

class CableClient
  attr_reader :url, :identifier, :rows, :room_id, :protocol
  attr_reader :message_bytes

  def initialize(port, session)
    @url = "ws://127.0.0.1:#{port}/cable"
    @socket = TCPSocket.new("127.0.0.1", port)
    @inbox = []
    @driver = WebSocket::Driver.client(self, protocols: ["actioncable-v1-json"])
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
    @rows = @revision = nil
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
    @identifier = @revision = @rows = nil
    @pending = false
    nil
  end

  def retry_subscription
    subscribe(room_id: room_id) if @pending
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
    delay = [0.25, 1][@retries]
    if delay
      @pending = true
      @retries += 1
    end
    delay
  end

  def receive(deadline, &heartbeat)
    while @inbox.empty?
      left = deadline - Process.clock_gettime(Process::CLOCK_MONOTONIC)
      return unless IO.select([@socket], nil, nil, [left, 0].max)
      @driver.parse(@socket.readpartial(65_536))
      heartbeat.call if heartbeat && @inbox.empty?
    end
    @inbox.shift
  end

  def apply(frame)
    if @revision.nil?
      raise "expected snapshot" unless frame.keys.sort == %w[rev rows type] && frame["type"] == "snapshot" && frame["rev"] == 0
      snapshot = frame.fetch("rows")
      validate_rows(snapshot)
      @rows = snapshot
      @retries = 0
    else
      raise "expected delta" unless frame.keys.sort == %w[order remove rev type upsert] && frame["type"] == "delta" && frame["rev"] == @revision + 1
      index = rows.to_h { |row| [row.fetch("id"), row] }
      remove = frame.fetch("remove")
      upsert = frame.fetch("upsert")
      validate_rows(upsert)
      raise "invalid removals" unless remove.is_a?(Array) && (remove & upsert.pluck("id")).empty?
      remove.each { |id| index.delete(id) { raise "unknown removal" } }
      upsert.each { |row| index[row.fetch("id")] = row }
      order = frame.fetch("order")
      raise "incorrect membership" unless index.size <= 50 && order.is_a?(Array) && order.sort == index.keys.sort
      @rows = index.fetch_values(*order)
    end
    @revision = frame.fetch("rev")
  end

  private

  def validate_rows(rows)
    raise "invalid rows" unless rows.is_a?(Array) && rows.size <= 50
    ids = rows.map do |row|
      raise "invalid projection" unless row.is_a?(Hash) && row.keys.sort == %w[body created_at id]
      raise "invalid value" unless row.values.all? { |value| value.nil? || value.is_a?(String) }
      row.fetch("id")
    end
    raise "invalid ids" unless ids.all?(String) && ids.uniq.size == ids.size
  end
end
