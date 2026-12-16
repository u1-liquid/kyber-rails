BEGIN;
CREATE EXTENSION IF NOT EXISTS kyber VERSION '0.1.1';
DO $$
BEGIN
  IF kyber.version() <> '0.1.1' THEN RAISE EXCEPTION 'Expected Kyber 0.1.1'; END IF;
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'chat_app') THEN
    CREATE ROLE chat_app LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD 'demo-only';
  END IF;
END $$;
ALTER ROLE chat_app SET search_path = public;
ALTER ROLE chat_app SET statement_timeout = '4s';
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA kyber FROM PUBLIC;
GRANT EXECUTE ON FUNCTION kyber.version(), kyber.subscribe(bigint,text,text[],text[],regrole),
  kyber.next(bigint,bigint,integer,bigint,pg_lsn,bigint), kyber.unsubscribe(bigint) TO chat_app;

CREATE TABLE IF NOT EXISTS rooms (id bigint PRIMARY KEY, guests_allowed boolean NOT NULL);
INSERT INTO rooms VALUES (1, true) ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS messages (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  room_id bigint NOT NULL DEFAULT 1 REFERENCES rooms,
  author text NOT NULL CHECK (length(author) BETWEEN 1 AND 32),
  body text NOT NULL CHECK (length(btrim(body)) BETWEEN 1 AND 500)
);
GRANT SELECT ON rooms, messages TO chat_app;
GRANT INSERT (author, body) ON messages TO chat_app;

CREATE OR REPLACE FUNCTION public.signal_access() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $acl$
BEGIN
  IF TG_OP = 'TRUNCATE' THEN
    PERFORM pg_notify('kyber_rails_acl_v1', '*');
  ELSE
    IF TG_OP <> 'INSERT' THEN
      PERFORM pg_notify('kyber_rails_acl_v1', encode(sha256(convert_to('room:' || OLD.id, 'UTF8')), 'hex'));
    END IF;
    IF TG_OP <> 'DELETE' THEN
      PERFORM pg_notify('kyber_rails_acl_v1', encode(sha256(convert_to('room:' || NEW.id, 'UTF8')), 'hex'));
    END IF;
  END IF;
  RETURN NULL;
END
$acl$;
CREATE OR REPLACE TRIGGER acl_row AFTER INSERT OR UPDATE OR DELETE ON rooms
  FOR EACH ROW EXECUTE FUNCTION public.signal_access();
CREATE OR REPLACE TRIGGER acl_all AFTER TRUNCATE ON rooms
  FOR EACH STATEMENT EXECUTE FUNCTION public.signal_access();
COMMIT;
