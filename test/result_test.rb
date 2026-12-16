require "test_helper"

class ResultTest < Minitest::Test
  include DigestFixture
  Result = Kyber::Rails::Result
  ProtocolError = Kyber::Rails::ProtocolError
  COLUMNS = [["id", 20], ["body", 25]]
  BASE = [%w[2 B], %w[1 A]]

  def setup
    @result = Result.new(columns: COLUMNS, limit: 2)
  end

  def test_digest_vectors
    assert_equal "2:895bb93a7a526a16:60dc120abfeb4065:e987ab30c5b92a73", Result.digest([%w[Ada 90], %w[Lin 80]])
    refute_equal Result.digest([[nil]]), Result.digest([[""]])
    assert_equal "0:0000000000000000:0000000000000000:0000000000000000", Result.digest([])
  end

  def test_apply_in_order
    assert_equal projected(BASE), @result.apply(whole(1, BASE))
    rows = [%w[2 B], %w[3 C]]
    ops = [["r", 1], ["a", 0, %w[3 C]], ["m", 1, 0]]
    assert_equal %w[2 3], @result.apply(edit(2, rows, ops)).map { |r| r.fetch("id") }
    assert_equal projected(rows), @result.apply(edit(3, rows))
    assert_equal [], @result.apply(edit(4, [], [["r", 0], ["r", 0]]))
    replacement = [["4", "雪"], ["5", nil]]
    assert_equal projected(replacement), @result.apply(whole(5, replacement))
  end

  def test_whole_rebases
    window = Kyber::Rails::Window.new
    window.accept(@result.apply(whole(1, BASE)))
    rows = [%w[3 C]]
    rebased = @result.apply(whole(7, rows))
    assert_equal projected(rows), rebased
    assert_equal({"type" => "delta", "rev" => 1, "remove" => %w[2 1], "upsert" => projected(rows), "order" => ["3"]}, window.accept(rebased))
    [7, 9].each { |n| assert_raises(ProtocolError) { @result.apply(edit(n, rows)) } }
    assert_equal projected(rows), @result.apply(edit(8, rows))
  end

  def test_atomic_failure
    assert_raises(ProtocolError) { @result.apply(edit(1, [])) }
    bad = [whole(7, [%w[1 A]]).merge("digest" => "bad"), whole(7, BASE).merge("cols" => COLUMNS.reverse),
           whole(7, BASE).merge("cols" => [["id", 20.0], ["body", 25]]),
           whole(7, BASE).merge("cols" => [["id", 20], ["secret", 25]]),
           whole(7, BASE).merge("cols" => COLUMNS + [["secret", 25]]),
           whole(7, BASE).merge("rows" => [["1", 3]]), whole(7, BASE).merge("edits" => []),
           whole(7, [[nil, "A"]]), whole(7, [["bad", "A"]]), whole(7, [["1"]]),
           whole(7, [%w[1 A hidden]]), whole(7, BASE * 2), whole(7, [BASE.first] * 2),
           whole(7, BASE).merge("rows" => [["1", "a" * 1_048_576]]),
           edit(2, BASE, [["r", 0]]), edit(2, [BASE.first] * 2, [["r", 1], ["a", 1, BASE.first]]),
           edit(2, BASE + [%w[3 C]], [["a", 2, %w[3 C]]])]
    [nil, 0, -1, 1.0, "7"].each { |n| bad.push(whole(n, BASE), edit(n, BASE)) }
    [["r", -1], ["r", 2], ["r", 0, 1], ["a", 3, %w[3 C]], ["m", 0, 2], ["m", 1.0, 0],
     ["x", 1], ["a", 0], nil].each { |op| bad << edit(2, BASE, [op]) }
    bad.each_with_index do |body, index|
      result = Result.new(columns: COLUMNS, limit: 2)
      result.apply(whole(1, BASE))
      assert_raises(ProtocolError, "case #{index}") { result.apply(body) }
      assert_equal projected(BASE), result.apply(edit(2, BASE))
    end
  end

  def test_retained_baseline_is_not_owned_by_caller
    rows = [["1", +"original"]]
    output = @result.apply(whole(1, rows))
    rows.first.last.replace("changed")
    output.first["body"] = "edited"
    assert_equal projected([%w[1 original]]), @result.apply(edit(2, [%w[1 original]]))
  end

  private

  def projected(rows)
    rows.map { |id, body| {"id" => id, "body" => body} }
  end

  def whole(n, rows)
    {"cols" => COLUMNS, "rows" => rows, "n" => n, "digest" => fixture_digest(rows)}
  end

  def edit(n, rows, edits = [])
    {"edits" => edits, "n" => n, "digest" => fixture_digest(rows)}
  end
end
