TRUNCATE mcp_runtime.schema_migrations;
CREATE FUNCTION mcp_runtime.interrupt_baseline() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF EXISTS (SELECT FROM mcp_runtime.schema_migrations) THEN
    RAISE EXCEPTION $msg$simulated baseline interruption$msg$;
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER interrupt_baseline BEFORE INSERT ON mcp_runtime.schema_migrations
  FOR EACH ROW EXECUTE FUNCTION mcp_runtime.interrupt_baseline();
