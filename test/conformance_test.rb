require "test_helper"

# Wire vectors and license from kybersql v0.1.1 (9d96e6d2ef909a47b82af513620fa5b323dd2905).
class ConformanceTest < Minitest::Test
  def vectors(name)
    JSON.parse(File.read(File.join(__dir__, "conformance", "#{name}.json")))
  end

  def test_digest
    vectors("digest").each do |example|
      assert_equal example.fetch("digest"), Kyber::Core::Result.digest(example.fetch("rows")), example.fetch("case")
    end
  end

  def test_settings
    vectors("settings").each do |example|
      parse = -> { Kyber::Settings.startup(example.fetch("options")) }
      if example["error"]
        assert_raises(ArgumentError, &parse)
      else
        assert_equal example.fetch("settings"), parse.call
      end
    end
  end

  def test_session
    session = vectors("session")
    results = Hash.new { |map, id| map[id] = Kyber::Core::Result.new }
    final = {}
    publication = Kyber::Core::Publication.new
    session.fetch("reads").flatten(1).each do |seq, sub, raw|
      next if sub == "-1"
      publication.accept(Integer(seq), Integer(sub), raw)&.each do |id, body|
        name = session.fetch("subscriptions").find { |s| s["id"] == id.to_s }.fetch("name")
        final[name] = if body.key?("error")
          { "error" => body.fetch("code") }
        else
          state = results[id].apply(body)
          { "cols" => state.cols, "rows" => state.rows }
        end
      end
    end
    assert_equal session.fetch("final"), final
  end
end
