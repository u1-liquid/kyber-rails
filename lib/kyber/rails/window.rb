module Kyber
  module Rails
    class Window
      def initialize
        @revision = -1
      end

      def accept(rows)
        current = {}
        rows.each do |row|
          id = row["id"]
          raise ArgumentError unless id.is_a?(String) && !current.key?(id)

          current[id] = row.transform_values { |value| value && -value }.freeze
        end
        order = current.keys
        return if @previous == current && @previous.keys == order

        frame = if @previous
          changed = current.reject { |id, row| @previous[id] == row }
          {"type" => "delta", "remove" => @previous.keys - order,
           "upsert" => copy_rows(changed), "order" => order}
        else
          {"type" => "snapshot", "rows" => copy_rows(current)}
        end
        @previous = current.freeze
        frame["rev"] = @revision += 1
        frame
      end

      private

      def copy_rows(index)
        index.values.map { |row| row.transform_values(&:dup) }
      end
    end
  end
end
