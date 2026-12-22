ALTER TABLE nodes ADD COLUMN join_certificate_der BLOB CHECK (length(join_certificate_der) > 0);

PRAGMA user_version = 15;
