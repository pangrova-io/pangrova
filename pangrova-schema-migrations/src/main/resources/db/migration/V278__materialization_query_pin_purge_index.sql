-- The expiry sweep only considers leased query readers, never refresh-attempt
-- holds. The ordered partial index supports one bounded, stable expiry page.
CREATE INDEX materialization_query_reader_pin_expiry_page
    ON materialization.reader_pins (expires_at, generation_id, reader_id)
    WHERE reader_kind='QUERY';
