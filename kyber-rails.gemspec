Gem::Specification.new do |spec|
  spec.name = "kyber-rails"
  spec.version = "0.1.0"
  spec.authors = ["u1-liquid"]
  spec.summary = "Stream ordered Kyber query results over Action Cable"
  spec.license = "MIT"
  spec.required_ruby_version = ">= 3.3"
  spec.files = Dir["lib/**/*.rb", "README.md", "LICENSE.txt"]
  spec.add_dependency "actioncable", "8.1.1"
  spec.add_dependency "activerecord", "8.1.1"
  spec.add_dependency "railties", "8.1.1"
  spec.add_dependency "pg", ">= 1.6", "< 1.8"
  spec.add_dependency "json", ">= 2.21", "< 4.0"
end