require "tmpdir"
require "fileutils"
require "pg"

module Database
  extend self
  attr_reader :admin, :writer, :directory

  FUNCTION = <<~SQL.freeze
    BEGIN
      IF TG_OP = 'TRUNCATE' THEN
        PERFORM pg_notify('kyber_rails_acl_v1', '*');
      ELSE
        IF TG_OP <> 'INSERT' THEN
          PERFORM pg_notify('kyber_rails_acl_v1', encode(sha256(convert_to(TG_ARGV[0] || OLD.id::text, 'UTF8')), 'hex'));
        END IF;
        IF TG_OP <> 'DELETE' THEN
          PERFORM pg_notify('kyber_rails_acl_v1', encode(sha256(convert_to(TG_ARGV[0] || NEW.id::text, 'UTF8')), 'hex'));
        END IF;
      END IF;
      RETURN NULL;
    END
  SQL

  def attach_reader!(directory)
    raise "invalid private cluster" unless ENV["RAILS_ENV"] == "test" && File.stat(directory).owned? &&
      File.stat(directory).mode & 077 == 0 && File.socket?(File.join(directory, ".s.PGSQL.5432"))
    @directory = directory
    @attached = true
  end

  def prepare!
    return if @admin || @attached
    raise "test only" unless ENV["RAILS_ENV"] == "test"
    ENV.delete_if { |name, _| name.start_with?("PG") || name.end_with?("DATABASE_URL") }
    @owner = Process.pid
    @directory = Dir.mktmpdir("kyber-")
    @data = File.join(directory, "data")
    raise "unsupported socket path" unless directory.match?(%r{\A/[a-zA-Z0-9_./-]+\z}) && directory.bytesize < 90
    system("initdb", "-D", @data, "-U", "postgres", "--no-locale", "-E", "UTF8", "--auth-local=trust",
           "--auth-host=reject", "--no-sync", out: File::NULL, exception: true)
    File.open(File.join(@data, "postgresql.conf"), "a") do |file|
      file.puts <<~CONF
        listen_addresses = ''
        unix_socket_directories = '#{directory}'
        unix_socket_permissions = 0700
        port = 5432
        wal_level = logical
        max_slot_wal_keep_size = '256MB'
        jit = off
        timezone = 'UTC'
        datestyle = 'ISO, MDY'
      CONF
    end
    system("pg_ctl", "-D", @data, "-l", File.join(directory, "server.log"), "-w", "-t", "15", "start", exception: true)
    PG.connect(**params("postgres"), dbname: "postgres") do |connection|
      raise "not private" unless connection.exec("SHOW data_directory").getvalue(0, 0) == @data &&
        connection.exec("SHOW listen_addresses").getvalue(0, 0).empty? && connection.server_version / 10000 == 18
      connection.exec("CREATE DATABASE kyber_rails_test")
    end
    @admin = PG.connect(params("postgres"))
    admin.exec("CREATE EXTENSION kyber")
    facts = admin.exec(<<~SQL).values.first
      SELECT current_database(), current_setting('wal_level'), extversion, kyber.version(), current_setting('jit'),
             (kyber.server()::jsonb->>'subscriptions')::int,
             current_setting('max_worker_processes')::int > 0 AND current_setting('max_replication_slots')::int > 0
      FROM pg_extension WHERE extname='kyber'
    SQL
    warn "private PG #{admin.server_version} socket only: #{facts.inspect}"
    raise "unexpected cluster" unless facts == %w[kyber_rails_test logical 0.1.1 0.1.1 off 0 t]
    bootstrap
    @writer = PG.connect(params("kyber_writer"))
    Minitest.after_run { shutdown if @owner == Process.pid }
  rescue Exception
    shutdown if @directory && @owner == Process.pid
    raise
  end

  def params(role)
    raise "cluster unavailable" unless directory
    {host: directory, port: 5432, dbname: "kyber_rails_test", user: role, connect_timeout: 5}
  end

  def reset!
    writer.exec(<<~SQL)
      TRUNCATE messages, rooms, users;
      INSERT INTO users VALUES (1), (2);
      INSERT INTO rooms VALUES (11, 1), (22, 2);
    SQL
  end

  def expected_rows(room_id)
    PG.connect(params("kyber_reader")) do |db|
      db.exec_params(<<~SQL, [room_id]).to_a
        SELECT id, body, created_at FROM messages WHERE room_id=$1
        ORDER BY created_at DESC, id DESC LIMIT 50
      SQL
    end
  end

  def counts(observer = admin)
    observer.exec(<<~SQL).values.first.map(&:to_i) << Kyber::Rails::Registry.size
      SELECT (kyber.server()::jsonb->>'subscriptions')::int,
             (SELECT count(*) FROM pg_stat_activity WHERE application_name='kyber-rails-reader')
    SQL
  end

  def shutdown
    Kyber::Rails::Registry.shutdown
    ActiveRecord::Base.connection_handler.clear_all_connections! if defined?(ActiveRecord::Base)
    @writer&.finish
    @admin&.finish
  ensure
    if File.exist?(File.join(@data, "postmaster.pid"))
      system("pg_ctl", "-D", @data, "-m", "fast", "-w", "-t", "15", "stop", exception: true)
    end
    raise "cluster still present" if File.exist?(File.join(@data, "postmaster.pid")) || File.exist?(File.join(directory, ".s.PGSQL.5432"))
    FileUtils.remove_entry_secure(directory)
    raise "cluster cleanup failed" if File.exist?(directory)
    warn "private PG stopped; PID, socket and directory absent"
    @directory = @admin = @writer = nil
  end

  private

  def bootstrap
    admin.exec(<<~SQL)
      CREATE ROLE kyber_reader LOGIN NOSUPERUSER NOBYPASSRLS;
      CREATE ROLE kyber_writer LOGIN NOSUPERUSER NOBYPASSRLS;
      ALTER ROLE kyber_reader SET search_path = public;
      ALTER ROLE kyber_reader SET statement_timeout = '4s';
      REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA kyber FROM PUBLIC;
      GRANT EXECUTE ON FUNCTION kyber.version(), kyber.subscribe(bigint,text,text[],text[],regrole),
        kyber.next(bigint,bigint,integer,bigint,pg_lsn,bigint), kyber.unsubscribe(bigint) TO kyber_reader;
      CREATE TABLE users(id bigint PRIMARY KEY);
      CREATE TABLE rooms(id bigint PRIMARY KEY, user_id bigint NOT NULL REFERENCES users ON DELETE CASCADE);
      CREATE TABLE messages(id bigint PRIMARY KEY, room_id bigint NOT NULL REFERENCES rooms ON DELETE CASCADE,
                            body text, created_at timestamp NOT NULL, secret text);
      GRANT SELECT ON users, rooms TO kyber_reader;
      GRANT SELECT(id, room_id, body, created_at) ON messages TO kyber_reader;
      GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON users, rooms, messages TO kyber_writer;
      CREATE FUNCTION public.signal_access() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog AS $$#{FUNCTION}$$;
    SQL
    %w[users rooms].each do |table|
      admin.exec(<<~SQL)
        CREATE TRIGGER acl_row AFTER INSERT OR UPDATE OR DELETE ON #{table}
          FOR EACH ROW EXECUTE FUNCTION public.signal_access('#{table.chop}:');
        CREATE TRIGGER acl_all AFTER TRUNCATE ON #{table}
          FOR EACH STATEMENT EXECUTE FUNCTION public.signal_access();
      SQL
    end
  end
end
