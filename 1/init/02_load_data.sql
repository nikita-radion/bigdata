DO $$
DECLARE
    f TEXT;
BEGIN
    FOR f IN SELECT pg_ls_dir('/data') LOOP
        IF f LIKE '%.csv' THEN
            EXECUTE format('COPY raw_data FROM %L WITH (FORMAT csv, HEADER true)', '/data/' || f);
        END IF;
    END LOOP;
END $$;
