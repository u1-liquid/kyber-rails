Gem::Specification.new do |spec|
  spec.name = "kyber-rails"
  spec.version = "0.1.0"
  spec.authors = [ "u1-liquid" ]
  spec.homepage = "https://github.com/u1-liquid/kyber-rails"
  spec.metadata["github_repo"] = "ssh://github.com/u1-liquid/kyber-rails"
  spec.summary = "Live PostgreSQL queries for Ruby, Active Record and Action Cable"
  spec.license = "MIT"
  spec.required_ruby_version = ">= 3.3"
  spec.files = Dir["lib/**/*.rb", "README.md", "LICENSE.txt"]

  spec.add_dependency "pg", ">= 1.6", "< 1.8"
  spec.add_dependency "json", ">= 2.21", "< 4.0"
end
