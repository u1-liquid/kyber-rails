module Kyber
  module Core
    class Window
      def initialize
        @revision = -1
      end

      def accept(state)
        return if @previous && @previous.cols == state.cols && @previous.rows == state.rows

        frame = if state.edits && @previous && state.cols == @previous.cols && state.base == @previous.rows
          { "type" => "delta", "edits" => state.edits }
        else
          { "type" => "snapshot", "cols" => state.cols, "rows" => state.rows }
        end
        @previous = state
        frame["rev"] = @revision += 1
        frame
      end
    end
  end
end
