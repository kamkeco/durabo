-- The end of the install: lock the schemas down and record the installation.

-- Functions are executable by PUBLIC by default. Nothing in Ripresa's schemas is: E20 adds the
-- roles that get access. Until then only the installing role (the owner) can call the API.
revoke all on all functions in schema ripresa from public;
revoke all on all functions in schema ripresa_v1 from public;
revoke all on all tables in schema ripresa from public;

insert into ripresa.installation (protocol, source_hash, installed_at) values (1, null, ripresa.now());
