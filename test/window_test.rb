require "test_helper"
require "json"

class WindowTest < Minitest::Test
  Window = Kyber::Rails::Window

  def test_reconstruct_window
    expected_messages = <<~JSONL.lines.map { |line| JSON.parse(line) }
      {"type":"snapshot","rev":0,"rows":[{"id":"2","body":"B","created_at":"2026-12-16 10:00:00"},{"id":"1","body":"A","created_at":"2026-12-16 10:00:00"}]}
      {"type":"delta","rev":1,"remove":["1"],"upsert":[{"id":"3","body":"C","created_at":"2026-12-16 10:00:00"}],"order":["3","2"]}
      {"type":"delta","rev":2,"remove":[],"upsert":[{"id":"2","body":"B!","created_at":"2026-12-16 10:00:00"}],"order":["3","2"]}
      {"type":"delta","rev":3,"remove":["3"],"upsert":[{"id":"1","body":"A","created_at":"2026-12-16 10:00:00"}],"order":["2","1"]}
    JSONL
    a, b, c, edited = %w[A B C B!].zip(%w[1 2 3 2]).map do |body, id|
      {"id" => id, "body" => body, "created_at" => "2026-12-16 10:00:00"}
    end
    states = [[b, a], [c, b], [c, edited], [edited, a]]
    window = Window.new
    frames = states.map { |rows| window.accept(rows) }
    assert_equal expected_messages, frames
    by_id = {}
    rebuilt = frames.map do |frame|
      frame.fetch("remove", []).each { |id| by_id.delete(id) }
      (frame["rows"] || frame.fetch("upsert")).each { |row| by_id[row.fetch("id")] = row }
      frame.fetch("order", by_id.keys).map { |id| by_id.fetch(id) }
    end
    assert_equal states, rebuilt
    assert_equal [%w[2 1], %w[3 2], %w[3 2], %w[2 1]], rebuilt.map { |rs| rs.map { |r| r.fetch("id") } }
    assert_equal "B!", rebuilt.last.first.fetch("body")
    assert_nil window.accept(rebuilt.last)
    assert_equal({"type" => "snapshot", "rev" => 0, "rows" => []}, Window.new.accept([]))
  end

  def test_reorder_only
    rows = %w[2 1].map { |id| {"id" => id} }
    window = Window.new
    window.accept(rows)
    assert_nil window.accept(rows)
    frame = window.accept(rows.reverse)
    assert_equal [[], [], %w[1 2], 1], frame.values_at("remove", "upsert", "order", "rev")
  end

  def test_invalid_keys_and_frame_mutation_do_not_damage_baseline
    window = Window.new
    row = {"id" => "9007199254740993", "body" => +"original"}
    frame = window.accept([row])
    frame.fetch("rows").first.fetch("body").replace("other")
    assert_raises(ArgumentError) { window.accept([row, row]) }
    assert_raises(ArgumentError) { window.accept([{"id" => nil}]) }
    assert_nil window.accept([{"id" => "9007199254740993", "body" => "original"}])
    assert_equal ["9007199254740993"], window.accept([]).fetch("remove")
  end
end
