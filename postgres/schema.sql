SET LOCAL search_path = construction, pg_catalog;
CREATE TYPE city_name AS ENUM ('Pune', 'Mumbai', 'Bengaluru');
CREATE TYPE floor_status AS ENUM ('planned', 'under_construction', 'completed', 'sold');

CREATE TABLE projects (
    project_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    project_name text NOT NULL CHECK (btrim(project_name) <> ''),
    city city_name NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now() CHECK (isfinite(created_at) AND created_at <= now()),
    UNIQUE (city, project_name)
);
CREATE TABLE rate_cards (
    rate_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    city city_name NOT NULL,
    inr_per_sqft numeric(14,2) NOT NULL CHECK (inr_per_sqft > 0 AND inr_per_sqft <> 'NaN'),
    effective_from timestamptz NOT NULL CHECK (isfinite(effective_from)),
    UNIQUE (city, effective_from)
);
CREATE TABLE floors (
    floor_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    project_id bigint NOT NULL REFERENCES projects,
    floor_number integer NOT NULL,
    area_sqft numeric(12,2) NOT NULL CHECK (area_sqft > 0 AND area_sqft <> 'NaN'),
    status floor_status NOT NULL DEFAULT 'planned',
    created_at timestamptz NOT NULL DEFAULT now() CHECK (isfinite(created_at) AND created_at <= now()),
    construction_started_at timestamptz,
    completed_at timestamptz,
    sold_at timestamptz,
    booked_rate_id bigint REFERENCES rate_cards,
    booked_inr numeric(26,2),
    UNIQUE (project_id, floor_number),
    CHECK ((status >= 'under_construction') = (construction_started_at IS NOT NULL)),
    CHECK ((status >= 'completed') = (completed_at IS NOT NULL)),
    CHECK ((status = 'sold') = (sold_at IS NOT NULL)),
    CHECK ((status = 'sold') = (booked_rate_id IS NOT NULL)),
    CHECK ((status = 'sold') = (booked_inr IS NOT NULL)),
    CHECK (construction_started_at BETWEEN created_at AND now()),
    CHECK (completed_at BETWEEN construction_started_at AND now()),
    CHECK (sold_at BETWEEN completed_at AND now())
);

-- Rate inserts and bookings take the same lock. The volatile trigger's
-- subsequent lookup gets a fresh snapshot after a competing writer commits.
CREATE FUNCTION lock_city(target city_name) RETURNS void LANGUAGE plpgsql
SET search_path = pg_catalog, construction AS $$
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'Rate changes and bookings require READ COMMITTED';
    END IF;
    PERFORM pg_advisory_xact_lock(73152, hashtext(target::text));
END $$;
CREATE FUNCTION serialize_card() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, construction AS $$
BEGIN
    PERFORM lock_city(NEW.city);
    RETURN NEW;
END $$;
CREATE TRIGGER rate_insert BEFORE INSERT ON rate_cards
FOR EACH ROW EXECUTE FUNCTION serialize_card();

CREATE FUNCTION enforce_floor_lifecycle() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, construction AS $$
DECLARE
    sale_city city_name;
    card rate_cards%ROWTYPE;
BEGIN
    IF TG_OP = 'DELETE' THEN
        IF OLD.status >= 'completed' THEN RAISE EXCEPTION 'Only early floors can be cancelled'; END IF;
        RETURN OLD;
    END IF;
    IF TG_OP = 'INSERT' THEN
        IF NEW.status <> 'planned' THEN RAISE EXCEPTION 'New floors must be planned'; END IF;
        RETURN NEW;
    END IF;
    IF OLD.status = 'sold' THEN RAISE EXCEPTION 'Bookings are immutable'; END IF;
    IF OLD.status >= 'completed' AND NEW.area_sqft <> OLD.area_sqft THEN
        RAISE EXCEPTION 'Completed area is immutable';
    END IF;
    IF (OLD.construction_started_at IS NOT NULL AND NEW.construction_started_at IS DISTINCT FROM OLD.construction_started_at)
       OR (OLD.completed_at IS NOT NULL AND NEW.completed_at IS DISTINCT FROM OLD.completed_at) THEN
        RAISE EXCEPTION 'Reached milestones are immutable';
    END IF;
    IF NEW.status = OLD.status THEN RETURN NEW; END IF;
    IF (OLD.status, NEW.status) NOT IN (
        ('planned'::floor_status, 'under_construction'::floor_status),
        ('under_construction', 'completed'), ('completed', 'sold')
    ) THEN RAISE EXCEPTION 'Invalid lifecycle transition'; END IF;
    IF NEW.status = 'sold' THEN
        SELECT city INTO STRICT sale_city FROM projects WHERE project_id = NEW.project_id;
        PERFORM lock_city(sale_city);
        SELECT * INTO card FROM rate_cards
        WHERE city = sale_city AND effective_from <= NEW.sold_at
        ORDER BY effective_from DESC LIMIT 1;
        IF NOT FOUND THEN RAISE EXCEPTION 'No historical rate for this booking'; END IF;
        NEW.booked_rate_id := card.rate_id;
        NEW.booked_inr := round(NEW.area_sqft * card.inr_per_sqft, 2);
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER floor_lifecycle BEFORE INSERT OR UPDATE OR DELETE ON floors
FOR EACH ROW EXECUTE FUNCTION enforce_floor_lifecycle();

GRANT SELECT ON projects, floors, rate_cards TO construction_writer, construction_cdc;
GRANT INSERT (project_name, city, created_at), UPDATE (project_name) ON projects TO construction_writer;
GRANT INSERT (city, effective_from, inr_per_sqft) ON rate_cards TO construction_writer;
GRANT INSERT (project_id, floor_number, area_sqft, created_at),
      UPDATE (area_sqft, status, construction_started_at, completed_at, sold_at),
      DELETE ON floors TO construction_writer;
CREATE PUBLICATION construction_pub FOR TABLE projects, floors, rate_cards
WITH (publish = 'insert,update,delete');
