require "test_helper"
require "support/scripted_pg"

class ReaderTest < Minitest::Test
  Query = Data.define(:sql, :columns, :limit, :connection_parameters) do
    def limits = Kyber::Client::DEFAULTS.merge(rows: limit)
    def pool = nil
    def executor = nil
    def role = nil
    def params = nil
    def settings = {}
  end
  KEY = "a" * 64
  ERROR = {"type" => "error", "code" => "unavailable"}
  RESET = {"type" => "reset"}

  def setup
    @pg = ScriptedPG.new
    @query = Query.new("SELECT id FROM messages LIMIT 1", [["id", 20]], 1, {host: "test", port: "5432"})
    @frames, @checks, @boots = Queue.new, Queue.new, Queue.new
    @time = 0.0
    @registry = Kyber::Rails::Registry.new(connector: ->(params) { @boots << params; @pg }, clock: -> { Process.clock_gettime(Process::CLOCK_MONOTONIC) + @time })
  end

  def teardown
    @release&.close
    @pg.draining = true
    @pg.reply unless @pg.closed? || @pg.reads.empty?
    @registry.shutdown
    @pg.finish unless @pg.closed?
  rescue IOError, Errno::EPIPE
    @registry.shutdown
  end

  def take(queue)
    queue.pop(timeout: 2) || flunk("missing event; checks=#{@checks.size} frames=#{@frames.size} live=#{@registry.size}")
  end

  def watch(key: KEY, alive: -> { true }, check: -> { true }, &emit)
    pg, checks = @pg, @checks
    policy = Object.new
    policy.define_singleton_method(:ready?) { pg.commands.any? { |sql, _| sql.include?("LISTEN") } }
    policy.define_singleton_method(:call) { |room:| checks << room; check.call }
    handle = @registry.start(@query, policy: policy, context: {room: key}, keys: [key], alive: alive,
                             &(emit || ->(message) { @frames << message }))
    refute_nil handle, "confirmed watch must reserve a slot"
    handle
  end

  def row(seq, sub, body)
    {"seq" => seq.to_s, "sub" => sub.to_s, "body" => body.to_json}
  end

  def whole(id = "1", n = 1)
    {"n" => n, "cols" => @query.columns, "rows" => [[id]], "digest" => Kyber::Rails::Result.digest([[id]])}
  end

  def page(*rows)
    take(@pg.reads)
    @pg.reply(rows)
  end

  def test_cursor_and_controls
    handle = watch
    assert_equal 7, take(@pg.starts)
    page
    page(row(0, 0, waiting: true), row(0, 0, waiting: {for: "transactions", seconds: 0.1, blockers: []}, epoch: 81))
    page(row(10, 7, whole))
    assert_equal "snapshot", take(@frames)["type"]
    page(row(10, 7, whole))
    page(row(13, 7, warning: "ignored"))
    page(row(19, 7, n: 2, edits: [], digest: whole["digest"]))
    page(row(26, 7, n: 3, edits: [["r", 0]], digest: Kyber::Rails::Result.digest([])))
    assert_equal ["delta", 1, [["r", 0]]], take(@frames).values_at("type", "rev", "edits")
    take(@pg.reads)
    2.times { handle.stop }
    @pg.reply
    assert_equal 7, take(@pg.stops)
    @registry.shutdown
    assert_equal [0, 0, 0, 10, 10, 13, 19, 26], @pg.after_values
    assert_equal 1, @checks.size
    assert_equal 1, @pg.owners.uniq.size
    sql, binds = @pg.commands.find { |statement, _| statement.include?("kyber.subscribe(") }
    refute_includes sql, @query.sql
    assert_equal @query.sql, binds[1]
    assert @pg.closed?
    assert_empty @pg.stops
    assert_equal 0, @registry.size
  end

  def test_stop_races
    @pg.pause_start = true
    handle = watch
    id = take(@pg.starts)
    2.times { handle.stop }
    @pg.registered(id)
    assert_equal id, take(@pg.stops)
    @registry.shutdown
    assert_empty @frames
    assert_empty @pg.reads
    assert_empty @pg.stops
    assert @pg.closed?
  end

  def test_recovery
    watch
    page(row(10, 7, whole.merge("continues" => true)))
    page(row(0, 0, expired: true, epoch: 81, told: 4))
    @pg.lease = 5
    page(row(0, 0, expired: true, epoch: 81, told: 5))
    assert_equal 7, take(@pg.stops)
    page(row(11, 8, whole("2")))
    assert_equal [["2"]], take(@frames).fetch("rows")
    assert_empty @frames
  end

  def test_epoch_change_discards_partial_and_restarts_cursor
    watch
    page(row(10, 7, whole.merge("continues" => true)))
    @pg.epoch = 82
    page(row(0, 0, epoch: 82, expired: true, told: 1))
    assert_equal [0, 1000, 82], take(@pg.reads).drop(1)
    @pg.reply([row(1, 8, whole("8"))])
    assert_equal [["8"]], take(@frames).fetch("rows")
    assert_empty @pg.stops
  end

  def test_missing_donor_discards_pending_data
    watch
    page(row(1, 7, whole.merge("continues" => true)))
    page(row(3, -2, same: "2 7:2"))
    assert_equal 7, take(@pg.stops)
    page(row(4, 8, whole("4")))
    assert_equal [["4"]], take(@frames).fetch("rows")
  end

  def test_idle_owner_lost
    live = true
    watch(alive: -> { live })
    take(@pg.reads)
    live = false
    @pg.reply
    assert_equal 7, take(@pg.stops)
    @registry.shutdown
    assert_equal [0], @pg.after_values
    assert_empty @frames
  end

  def test_invalidation_during_registration
    @pg.pause_start = true
    allowed = true
    watch(check: -> { allowed })
    id = take(@pg.starts)
    allowed = false
    @pg.notify(KEY)
    @pg.registered(id)
    assert_equal id, take(@pg.stops)
    assert_equal ERROR, take(@frames)
    assert_equal 2, @checks.size
    assert_empty @pg.reads
  end

  def test_stale_allow_cannot_register
    @release = Queue.new
    entered = Queue.new
    watch(check: -> { entered << true; @release.pop })
    take(entered)
    @pg.notify(KEY)
    take(@pg.drained)
    @pg.notify(KEY)
    take(@pg.drained)
    @release << true
    take(entered)
    @release << false
    assert_equal ERROR, take(@frames)
    assert_empty @pg.starts
  end

  def pair(&first)
    donor = watch(&first)
    assert_equal 7, take(@pg.progress)
    sibling = watch(key: "b" * 64)
    loop do
      event = take(@pg.progress)
      break if event == 8
      page
    end
    [donor, sibling]
  end

  def test_donor_stop_between_pages
    donor, sibling = pair
    page(row(10, 7, whole.merge("continues" => true)))
    assert_equal 10, take(@pg.reads)[1]
    assert_empty @frames
    donor.stop
    @pg.reply([row(19, -2, same: "10 8:4")])
    assert_equal 7, take(@pg.stops)
    assert_equal [["1"]], take(@frames).fetch("rows")
    assert_equal 19, take(@pg.reads)[1]
    @pg.reply([row(19, -2, same: "10 8:4"), row(22, 8, n: 5, edits: [["r", 0]], digest: Kyber::Rails::Result.digest([]))])
    assert_equal 1, take(@frames).fetch("rev")
    sibling.stop
  end

  def await_registration(id)
    loop do
      event = take(@pg.progress)
      return if event == id
      page if event == :next
    end
  end

  def test_bad_digest_only_resets_one_target
    pair
    take(@pg.progress)
    page(row(1, 7, whole.merge("digest" => "bad", "continues" => true)), row(2, 8, whole("8")))
    assert_equal 7, take(@pg.stops)
    assert_equal [["8"]], take(@frames).fetch("rows")
    await_registration(9)
    take(@pg.progress)
    page(row(3, 9, whole.merge("digest" => "bad")))
    await_registration(10)
    page(row(4, 10, whole.merge("digest" => "bad")))
    assert_equal ERROR, take(@frames)
    page(row(5, 8, whole("9", 7)))
    assert_equal 1, take(@frames).fetch("rev")
  end

  def test_transmit_failure
    attempts = Queue.new
    pair { |message| attempts << message; false }
    page(row(1, 7, whole))
    assert_equal "snapshot", take(attempts)["type"]
    page(row(2, 8, whole("8")))
    assert_equal "snapshot", take(@frames)["type"]
    page(row(3, 8, whole("9", 2)))
    assert_equal 1, take(@frames)["rev"]
    assert_equal 7, take(@pg.stops)
    assert_empty attempts
  end

  def test_inflight_write_coalesces_and_sibling_progresses
    @release = Queue.new
    entered = Queue.new
    pair { |message| entered << message; @release.pop if message["rev"] == 0; true }
    page(row(1, 7, whole))
    assert_equal 0, take(entered)["rev"]
    page(row(2, 7, whole("2", 2)))
    page(row(3, 7, whole("3", 3)), row(4, 8, whole("8")))
    assert_equal [["8"]], take(@frames)["rows"]
    @release << true
    assert_equal [1, "snapshot", [["3"]]], take(entered).values_at("rev", "type", "rows")
    assert_empty entered
  end

  def test_reauthorization_uses_fresh_baseline_and_retains_revision
    watch
    assert_equal 7, take(@pg.starts)
    page(row(1, 7, whole))
    assert_equal 0, take(@frames)["rev"]
    @pg.notify(KEY)
    page(row(2, 7, whole("2", 2)))
    assert_equal 7, take(@pg.stops)
    assert_equal 8, take(@pg.starts)
    page(row(3, 8, whole), row(4, 8, whole("3", 7)))
    assert_equal [1, "snapshot", [["3"]]], take(@frames).values_at("rev", "type", "rows")
    assert_equal 2, @checks.size
    assert_empty @frames
  end

  def test_revocation_discards_queued_data_behind_claimed_write
    @release = Queue.new
    allowed = true
    watch(check: -> { allowed }) do |message|
      @frames << message
      @release.pop if message["type"] == "snapshot"
      true
    end
    page(row(1, 7, whole))
    assert_equal "snapshot", take(@frames)["type"]
    page(row(2, 7, whole("2", 2)))
    assert_equal 2, take(@pg.reads)[1]
    allowed = false
    @pg.notify(KEY)
    @pg.reply
    assert_equal 7, take(@pg.stops)
    @release << true
    assert_equal ERROR, take(@frames)
    @registry.shutdown
    assert_empty @frames
    assert_equal 2, @checks.size
  end

  def test_group_loss_reserves_terminal_behind_claimed_write
    @release = Queue.new
    watch do |message|
      @frames << message
      @release.pop if message["type"] == "snapshot"
      true
    end
    page(row(1, 7, whole))
    assert_equal "snapshot", take(@frames)["type"]
    page(row(2, 999, whole))
    take(@pg.finished)
    @release << true
    assert_equal RESET, take(@frames)
    @registry.shutdown
    assert_empty @frames
    assert_equal 0, @registry.size
  end

  def test_failed_unsubscribe_fences_survivor
    donor, = pair
    @pg.fail_stop = true
    take(@pg.reads)
    reads = @pg.after_values.size
    donor.stop
    @pg.reply
    assert_equal 7, take(@pg.stops)
    assert_equal RESET, take(@frames)
    take(@pg.finished)
    assert_equal reads, @pg.after_values.size
    assert_empty @pg.stops
  end

  def test_malformed_notification_fences_everyone
    pair
    @pg.notify("malformed")
    assert_equal [RESET, RESET], [take(@frames), take(@frames)]
    take(@pg.finished)
    assert_empty @frames
  end

  def test_check_deadline_fences_late_allow
    @release = Queue.new
    watch(check: -> { @release.pop })
    take(@checks)
    @time = 5.0
    @pg.notify("b" * 64)
    assert_equal ERROR, take(@frames)
    @release << true
    @registry.shutdown
    assert_empty @pg.starts
    assert_empty @frames
  end

  def test_lease_change_on_cancelled_registration
    watch
    take(@pg.starts)
    take(@pg.progress)
    @pg.pause_start = true
    second = watch(key: "b" * 64)
    while take(@pg.progress) == :next
      page
    end
    second.stop
    @pg.lease = 5
    @pg.pause_start = false
    @pg.registered(8)
    assert_equal [7, 8], [take(@pg.stops), take(@pg.stops)].sort
    page(row(1, 9, whole))
    assert_equal 0, take(@frames)["rev"]
    assert_empty @frames
  end

  def test_ambiguous_registration_is_reported_without_disclosing_sql
    @pg.pause_start = true
    _, err = capture_io do
      watch
      take(@pg.starts)
      @pg.reply([])
      assert_equal RESET, take(@frames)
      @registry.shutdown
    end
    assert_empty @pg.reads
    assert_empty @pg.stops
    assert_equal "kyber-rails: cleanup uncertain\n", err
  end

  def test_failed_boot_releases_slot
    @registry = Kyber::Rails::Registry.new(connector: ->(_) { raise PG::Error, "private" })
    watch
    assert_equal ERROR, take(@frames)
    @registry.shutdown
    assert_empty @frames
    assert_equal 0, @registry.size
  end

  def test_generation_reuse_after_last_stop
    old = watch
    page(row(10, 7, whole))
    assert_equal 0, take(@frames)["rev"]
    take(@pg.reads)
    old.stop
    @pg.reply
    take(@pg.finished)
    @pg = ScriptedPG.new
    current = watch
    assert_equal 7, take(@pg.starts)
    old.stop
    page(row(1, 7, whole("2")))
    assert_equal [["2"]], take(@frames)["rows"]
    take(@pg.reads)
    current.stop
    @pg.reply
    assert_equal 7, take(@pg.stops)
    @registry.shutdown
    refute @pg.owners.any?(&:alive?)
  end

  {zero: [0, 0, {epoch: 0, waiting: true}], changed: [0, 0, {epoch: -1, expired: true, told: 1}],
   foreign: [11, 99, {warning: "x"}], proof: [11, -1, {}], malformed: [11, 7, []]}.each do |name, args|
    define_method("test_interrupted_publication_#{name}") do
      pair
      page(row(10, 7, whole.merge("continues" => true)))
      page(row(*args))
      assert_equal [RESET, RESET], [take(@frames), take(@frames)]
      @registry.shutdown
      assert_empty @frames
    end
  end

  def test_raising_write_does_not_retry_or_close_sibling
    attempted = Queue.new
    pair { |frame| attempted << frame; raise IOError }
    page(row(1, 7, whole))
    assert_equal "snapshot", take(attempted)["type"]
    page(row(2, 8, whole("8")))
    assert_equal "snapshot", take(@frames)["type"]
    assert_equal 7, take(@pg.stops)
    assert_empty attempted
  end

  {oid: :repair, gap: :repair, oversize: ERROR, query: ERROR.merge("error" => "sensitive statement")}.each do |fault, expected|
    define_method("test_isolated_#{fault}") do
      first = Queue.new
      pair { |frame| first << frame }
      take(@pg.progress)
      page(row(1, 7, whole))
      assert_equal 0, take(first)["rev"]
      bad = case fault
      when :oid then whole.merge("cols" => [["id", -1]])
      when :gap then {"n" => 3, "edits" => [], "digest" => whole["digest"]}
      when :oversize then whole.merge("rows" => [["1" * (1 << 20)]])
      when :query then {"error" => "sensitive statement"}
      end
      take(@pg.progress)
      page(row(2, 7, bad.merge("continues" => true)), row(3, 8, whole("8")))
      if expected == :repair
        assert_equal 7, take(@pg.stops)
        await_registration(9)
        page(row(4, 9, whole("4")))
        assert_equal [1, [["4"]]], take(first).values_at("rev", "rows")
      else
        assert_equal expected, take(first)
        assert_equal 7, take(@pg.stops)
      end
      assert_equal 0, take(@frames)["rev"]
      page(row(5, 8, whole("9", 5)))
      assert_equal 1, take(@frames)["rev"]
      assert_empty first
    end
  end

  def test_failed_control_is_terminal
    watch
    page(row(0, 0, failed: "sensitive failure"))
    assert_equal ERROR, take(@frames)
    @registry.shutdown
    assert_empty @frames
    assert_equal 7, take(@pg.stops)
  end

  def test_old_expiry_is_ignored_before_new_snapshot
    watch
    page(row(0, 0, expired: true, epoch: 81, told: 3))
    page(row(5, 7, whole))
    assert_equal "snapshot", take(@frames)["type"]
  end

  def waiting_pages(count)
    count.times do
      take(@pg.reads)
      @time += 4
      @pg.reply([row(0, 0, waiting: true)])
    end
  end

  def replace_subscription
    take(@pg.reads)
    @pg.notify(KEY)
    take(@pg.drained)
    @pg.reply
    assert_equal take(@pg.starts), take(@pg.stops)
  end

  def test_replacement_whole_deadline_expires_after_successful_snapshot
    watch
    page(row(1, 7, whole))
    assert_equal 0, take(@frames)["rev"]
    replace_subscription
    waiting_pages(4)
    assert_equal ERROR, take(@frames)
    assert_equal 8, take(@pg.stops)
    assert_empty @frames
  end

  def test_unchanged_whole_satisfies_replacement_deadline_without_new_revision
    watch
    page(row(1, 7, whole))
    assert_equal 0, take(@frames)["rev"]
    replace_subscription
    page(row(2, 8, whole))
    waiting_pages(4)
    page(row(3, 8, whole("3", 2)))
    assert_equal ["snapshot", 1, [["3"]]], take(@frames).values_at("type", "rev", "rows")
    assert_empty @frames
    replace_subscription
    waiting_pages(4)
    assert_equal ERROR, take(@frames)
    assert_equal 9, take(@pg.stops)
  end

  def test_invalidation_does_not_extend_initial_deadline
    watch
    waiting_pages(2)
    replace_subscription
    waiting_pages(2)
    assert_equal ERROR, take(@frames)
    assert_equal 8, take(@pg.stops)
  end

  def test_second_signal_does_not_extend_pending_rebase
    watch
    page(row(1, 7, whole))
    assert_equal 0, take(@frames)["rev"]
    replace_subscription
    waiting_pages(2)
    replace_subscription
    waiting_pages(2)
    assert_equal ERROR, take(@frames)
    assert_equal 9, take(@pg.stops)
    assert_empty @frames
  end

  def test_initial_deadline_checked_after_encoding_before_claim
    watch do |frame, &claim|
      @time += 2 if frame["type"] == "snapshot"
      claim.call ? @frames << frame : :stale
    end
    waiting_pages(3)
    take(@pg.reads)
    @time += 2
    @pg.reply([row(1, 7, whole)])
    assert_equal ERROR, take(@frames)
  end

  def test_first_snapshot_deadline_survives_waiting
    watch
    take(@pg.reads)
    @time += 4
    3.times do
      @pg.reply([row(0, 0, waiting: true)])
      take(@pg.reads)
      @time += 4
    end
    @pg.reply([row(20, 7, whole)])
    assert_equal ERROR, take(@frames)
    @registry.shutdown
    assert_empty @frames
  end

  def test_stale_denial_cannot_cancel_new_grant
    @release = Queue.new
    watch(check: -> { @release.pop })
    take(@checks)
    @pg.notify(KEY)
    take(@pg.drained)
    @pg.notify(KEY)
    take(@pg.drained)
    @release << false
    take(@checks)
    @release << true
    page(row(1, 7, whole))
    assert_equal 0, take(@frames)["rev"]
  end

  def test_policy_lane_does_not_block_sibling
    @release = Queue.new
    held = watch(check: -> { @release.pop })
    take(@checks)
    watch(key: "b" * 64)
    page(row(1, 7, whole))
    assert_equal 0, take(@frames)["rev"]
    held.stop
    @release << true
    page(row(3, 7, whole("2", 2)))
    assert_equal 1, take(@frames)["rev"]
    assert_equal 1, @pg.starts.size
  end

  def test_setup_failure
    @pg.version = "0.1.0"
    watch
    assert_equal ERROR, take(@frames)
    @registry.shutdown
    assert @pg.closed?
    assert_empty @pg.starts
    assert_empty @checks
  end

  def test_failed_owner_launch_releases_descriptors
    Thread.stub(:new, ->(*) { raise ThreadError }) do
      assert_nil @registry.start(@query, policy: nil, context: {}, keys: [KEY], alive: -> { true }) { flunk }
    end
    reader = @registry.instance_variable_get(:@readers).values.first
    @registry.shutdown
    assert reader.instance_variable_get(:@read).closed?
    assert reader.instance_variable_get(:@write).closed?
  end

  def test_worker_launch_failure
    spawn = Thread.method(:new)
    parent = Thread.current
    Thread.stub(:new, ->(&block) { raise ThreadError unless Thread.current == parent; spawn.call(&block) }) do
      watch
      assert_equal ERROR, take(@frames)
    end
    assert_empty @boots
  end

  def test_policy_queue_failure
    watch
    take(@pg.reads)
    @registry.instance_variable_get(:@readers).values.first.instance_variable_get(:@checks).close
    @pg.notify(KEY)
    take(@pg.drained)
    @pg.reply
    assert_equal ERROR, take(@frames)
    assert_equal 7, take(@pg.stops)
  end

  def test_invalidation_before_transport_claim
    entered = Queue.new
    @release = Queue.new
    allowed = true
    watch(check: -> { allowed }) do |frame, &claim|
      if frame != ERROR
        entered << true
        @release.pop
      end
      claim && !claim.call ? :stale : @frames << frame
    end
    page(row(1, 7, whole))
    take(entered)
    allowed = false
    @pg.notify(KEY)
    take(@pg.drained)
    @release << true
    page
    assert_equal ERROR, take(@frames)
    assert_empty @frames
  end

  def test_projected_frame_overflow
    @query = @query.with(columns: [["id", 20], ["body", 25]], limit: 50)
    rows = 50.times.map { |i| [i.to_s, ""] }
    max = Kyber::Rails::Result::MAX_BYTES
    rows.first[1] = "x" * (max - JSON.generate(rows).bytesize - 50)
    body = {n: 1, cols: @query.columns, rows: rows, digest: Kyber::Rails::Result.digest(rows)}
    assert_operator JSON.generate(rows).bytesize, :<, max
    assert_operator JSON.generate(body).bytesize, :>, max
    watch
    page(row(1, 7, body))
    assert_equal ERROR, take(@frames)
  end

  def test_capacity_and_single_boot
    @release = Queue.new
    check = -> { @release.pop }
    handles = 12.times.map { Thread.new { watch(check: check) } }.map(&:value)
    52.times { handles << watch(check: check) }
    assert_equal 64, @registry.size
    assert_nil @registry.start(@query, policy: nil, context: {}, keys: [KEY], alive: -> { true }) { flunk }
    take(@boots)
    assert_empty @boots
    handles.each(&:stop)
    @release.close
    @registry.shutdown
    assert_equal 0, @registry.size
    assert_empty @pg.starts
    assert @pg.closed?
    @pg = ScriptedPG.new
    @release = Queue.new
    second = 64.times.map { watch(check: check) }
    assert_equal 64, @registry.size
    second.each(&:stop)
  end
end

class PublicationTest < Minitest::Test
  Publication = Kyber::Rails::Publication
  ProtocolError = Kyber::Rails::ProtocolError
  COLUMNS = [["id", 20], ["body", 25]]

  def whole(id)
    rows = [[id, "body #{id}"]]
    {"cols" => COLUMNS, "rows" => rows, "digest" => Kyber::Rails::Result.digest(rows), "n" => 1}
  end

  def test_packed_aliases_across_pages
    publication = Publication.new
    first = whole("1")
    second = whole("2")
    assert_nil publication.accept(10, 7, first.merge("continues" => true).to_json)
    assert_nil publication.accept(12, 6, second.merge("continues" => true).to_json)
    records = publication.accept(19, -2, '{"same":"10 8:1 9:4;12 11:2"}')
    assert_equal [7, 6, 8, 9, 11], records.map(&:first)
    assert_equal [1, 1, 1, 4, 2], records.map { |_, body| body.fetch("n") }
    assert_equal [first, first.merge("n" => 4), second.merge("n" => 2)], records.drop(2).map(&:last)
    records.reject { |id, _| id == 7 }.each do |id, body|
      result = Kyber::Rails::Result.new(limit: 2)
      expected = [6, 11].include?(id) ? "2" : "1"
      assert_equal [[expected, "body #{expected}"]], result.apply(body).rows
      assert_empty result.apply({"edits" => [["r", 0]], "n" => body.fetch("n") + 1,
                                 "digest" => "0:0000000000000000:0000000000000000:0000000000000000"}).rows
    end
  end

  def test_continuation_only_on_final_expansion
    publication = Publication.new
    assert_nil publication.accept(1, 7, whole("1").merge("continues" => true).to_json)
    assert_nil publication.accept(2, -2, '{"same":"1 8:2 9:3","continues":true}')
    records = publication.accept(3, 8, '{"warning":"ignored"}')
    assert_equal [7, 8, 9, 8], records.map(&:first)
    assert_equal [true, nil, true, nil], records.map { |_, body| body["continues"] }
    assert_raises(FrozenError) { records.first.last.fetch("rows").first.last.replace("corrupt") }
    assert_raises(ProtocolError) { publication.accept(4, -2, '{"same":"1 8:3"}') }
  end

  def test_broken_references_and_framing
    ["", "10", "10 8", "10 8:0", "10 0:1", "10 -1:1", "10 8:1;", "10 8:1;11 9:1", "10 8:1x",
     "11 8:1", "12 8:1", "13 8:1", "10 8:9223372036854775808"].each do |same|
      publication = Publication.new
      publication.accept(10, 7, whole("1").merge("continues" => true).to_json)
      publication.accept(11, 7, '{"warning":"ignored","continues":true}')
      assert_raises(ProtocolError, same) { publication.accept(12, -2, {"same" => same}.to_json) }
    end
    publication = Publication.new
    publication.accept(10, 7, whole("1").merge("continues" => true).to_json)
    publication.accept(11, -2, '{"same":"10 8:1","continues":true}')
    assert_raises(ProtocolError) { publication.accept(12, -2, '{"same":"11 9:1"}') }
    [[-1, '{}'], [0, '{}'], [7, '[]'], [7, '{'], [7, '{"same":"1 2:3"}'],
     [7, '{"edits":[],"continues":1}'], [7, '{"edits":[],"n":1,"\\u006e":2}'],
     [-2, '{"same":null}']].each do |sub, raw|
      assert_raises(ProtocolError) { Publication.new.accept(10, sub, raw) }
    end
  end

  def test_partial_publication_budget
    now = 1.0
    publication = Publication.new(clock: -> { now })
    publication.accept(1, 7, '{"warning":"ignored","continues":true}')
    now = 5.9
    publication.accept(2, 7, '{"warning":"ignored","continues":true}')
    now = 6.0
    assert_raises(ProtocolError) { publication.check_deadline! }
    publication = Publication.new
    raw = {"warning" => "x" * (1 << 19), "continues" => true}.to_json
    31.times { |i| assert_nil publication.accept(i + 1, 7, raw) }
    assert_raises(ProtocolError) { publication.accept(32, 7, raw) }
  end
end
