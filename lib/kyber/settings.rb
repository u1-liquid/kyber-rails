module Kyber
  module Settings
    module_function

    def startup(options, strict: false)
      raise ArgumentError if options.to_s.end_with?("\\")
      result = {}
      tokens = options.to_s.scan(/(?:\\.|[^\\\s])+/).map { |s| s.gsub(/\\(.)/, '\1') }
      until tokens.empty?
        flag = tokens.shift
        entry = case flag
        when "-c" then tokens.shift
        when /\A-c./ then flag[2..]
        when /\A--./ then flag[2..]
        when /\Aendpoint=.+/
          raise ArgumentError if strict
          next
        else raise ArgumentError, "unsupported startup option"
        end
        name, separator, value = entry.to_s.partition("=")
        raise ArgumentError if separator.empty?
        name = name.tr("-", "_")
        if reserved?(name)
          raise ArgumentError if strict
          next
        end
        result[name] = value
      end
      result
    end

    def reserved?(name)
      /\A(?:kyber\.|(?:role|session_authorization|client_encoding|server_encoding|application_name|row_security)\z)/i.match?(name)
    end

    def normalize(settings)
      raise ArgumentError unless settings.is_a?(Hash)
      settings.each_with_object({}) do |(key, value), result|
        name = key.to_s.downcase
        raise ArgumentError if reserved?(name) || !/\A[a-z_][a-z_0-9]*(?:\.[a-z_][a-z_0-9]*)*\z/.match?(name)
        name = { "timezone" => "TimeZone", "datestyle" => "DateStyle" }.fetch(name, name)
        raise ArgumentError if result.key?(name) || !value.is_a?(String) || value.include?("\0")
        result[name] = -value
      end
    end
  end
end
