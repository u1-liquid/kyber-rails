module RoomAccess
  extend self
  SIGNAL = Rails.root.join("db/setup.sql").read.split("$acl$").fetch(1).freeze

  def keys(room_id:)
    [ Digest::SHA256.hexdigest("room:#{room_id}").freeze ].freeze
  end

  def ready?
    fresh do |db|
      triggers = db.select_rows(<<~SQL)
        SELECT t.tgname, t.tgtype, p.prosrc
        FROM pg_trigger t JOIN pg_proc p ON p.oid = t.tgfoid
        WHERE t.tgrelid = 'public.rooms'::regclass AND t.tgfoid = 'public.signal_access()'::regprocedure
          AND t.tgenabled IN ('O','A') AND t.tgnargs = 0 AND t.tgqual IS NULL AND t.tgattr = ''::int2vector
          AND p.proconfig = ARRAY['search_path=pg_catalog']
          AND current_setting('session_replication_role') = 'origin' AND NOT pg_is_in_recovery()
        ORDER BY 1
      SQL
      triggers == [ [ "acl_all", 32, SIGNAL ], [ "acl_row", 29, SIGNAL ] ]
    end
  end

  def call(room_id:)
    fresh { Room.exists?(id: room_id, guests_allowed: true) }
  end

  private

  def fresh(&block)
    ActiveRecord::Base.connected_to(role: :writing) do
      ActiveRecord::Base.with_connection do |db|
        next false if db.transaction_open?
        ActiveRecord::Base.uncached { block.call(db) }
      end
    end
  end
end
