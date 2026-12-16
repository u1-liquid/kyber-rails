# Run without Bundler or -Ilib, against a clean local gem installation.
require "kyber"

spec = Gem.loaded_specs.fetch("kyber-rails")
root = File.realpath(spec.full_gem_path)
abort "wrong gem home" unless root.start_with?(File.realpath(ENV.fetch("GEM_HOME")) + "/")
source, = Kyber::Client.instance_method(:subscribe).source_location
abort "loaded checkout" unless File.realpath(source).start_with?(root + "/")
abort "core loaded Rails" if defined?(Rails) || defined?(ActiveRecord) || defined?(ActionCable)

case ARGV.fetch(0)
when "core"
  %w[rails activerecord actioncable].each do |name|
    abort "unexpected #{name}" unless Gem::Specification.find_all_by_name(name).empty?
  end
when "rails"
  require "rails"
  require "active_record"
  require "action_cable"
  require "kyber-rails"
  channel = Class.new(ActionCable::Channel::Base) { include Kyber::Rails::Channel }
  abort "missing adapter" unless Kyber.respond_to?(:subscribe) && channel.private_method_defined?(:stream_from_query)
  puts "Rails #{Rails.version}"
else
  abort "expected core or rails"
end
puts "#{ARGV.first}: #{spec.full_name} loaded from #{source}"
