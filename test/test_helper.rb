require "minitest/autorun"
require "minitest/mock"
require "kyber-rails"

module DigestFixture
  def fixture_digest(rows)
    hashes = rows.map do |row|
      bytes = row.flat_map do |cell|
        size = cell ? cell.bytesize : -1
        [ 0, 8, 16, 24 ].map { |shift| (size >> shift) & 255 } + cell.to_s.bytes
      end
      bytes.reduce(14695981039346656037) { |h, byte| ((h ^ byte) * 1099511628211) % (2**64) }
    end
    "%d:%016x:%016x:%016x" % [ rows.size, hashes.reduce(0, :^), hashes.first || 0, hashes.last || 0 ]
  end
end
