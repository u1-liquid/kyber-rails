require "test_helper"

class WindowTest < Minitest::Test
  include DigestFixture
  def setup
    @result = Kyber::Core::Result.new
    @window = Kyber::Core::Window.new
  end

  def state(n, rows, edits = nil)
    payload = edits ? { "edits" => edits } : { "cols" => [ [ "v", 25 ], [ "v", 25 ] ], "rows" => rows }
    @result.apply(payload.merge("n" => n, "digest" => fixture_digest(rows)))
  end

  def test_reconstruct_window
    a, b, c, edited = [ %w[1 A], %w[2 B], %w[3 C], %w[2 B!] ]
    rows = @window.accept(state(1, [ b, a ])).fetch("rows").dup
    [ [ [ c, b ], 1, 0, c ], [ [ c, edited ], 1, 1, edited ], [ [ edited, a ], 0, 1, a ] ].each_with_index do |(expected, i, j, row), index|
      edits = [ [ "r", i ], [ "a", j, row ] ]
      frame = @window.accept(state(index + 2, expected, edits))
      assert_equal({ "type" => "delta", "rev" => index + 1, "edits" => edits }, frame)
      rows.delete_at(frame["edits"][0][1])
      rows.insert(*frame["edits"][1].drop(1))
      assert_equal expected, rows
    end
  end

  def test_reorder_and_skipped_base
    a, b = [ [ nil, "A" ], [ "9007199254740993", "B" ] ]
    first = @window.accept(state(1, [ a, a, b ]))
    assert_raises(FrozenError) { first["rows"][2][1].replace("bad") }
    moved = state(2, [ b, a, a ], [ [ "m", 2, 0 ] ])
    assert_equal [ [ "m", 2, 0 ] ], @window.accept(moved).fetch("edits")
    assert_nil @window.accept(moved)
    state(3, [ a, a ], [ [ "r", 0 ] ])
    assert_equal [ "snapshot", 2, [] ], @window.accept(state(4, [], [ [ "r", 0 ], [ "r", 0 ] ])).values_at("type", "rev", "rows")
  end
end
