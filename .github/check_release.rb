abort "Expected u1-liquid/kyber-rails on main" unless ENV.fetch("GITHUB_REPOSITORY") == "u1-liquid/kyber-rails" &&
  ENV.fetch("GITHUB_REF") == "refs/heads/main"

spec = Gem::Specification.load("kyber-rails.gemspec") or abort "Invalid gemspec"
abort "Version must match #{spec.version}" unless ENV.fetch("EXPECTED_VERSION") == spec.version.to_s

case ENV.fetch("MODE")
when "verify"
  abort "Supply the original SHA256" unless ENV.fetch("ORIGINAL_SHA256").match?(/\A[0-9a-f]{64}\z/)
when "publish"
  abort "Use verify for recovery" unless ENV.fetch("ORIGINAL_SHA256").empty?
  abort "Do not rerun publication" unless ENV.fetch("GITHUB_RUN_ATTEMPT") == "1"
else
  abort "Unknown release mode"
end
