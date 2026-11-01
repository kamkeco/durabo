// `ripresa/admin`: the parts of the client that tools built on this SDK share with it, re-exported
// as they are, for the Ripresa CLI (cli/, epic E19): connection settings and limits, protocol
// negotiation and migrate, SQLSTATE mapping, and the value profile's checks. Nothing here opens a
// pool or starts a worker, and no module it pulls in loads `pg` at run time, so a tool bundles its
// own driver.

export { clientConfig, isConnectionError, type Limits, producerLimits, SDK_NAME, SDK_VERSION } from './conn.ts';
export { isTransient, mapDbError, owned, sqlstate, TRANSIENT_RETRIES } from './dberrors.ts';
export { ProtocolMismatchError, RipresaError, ValueProfileError } from './errors.ts';
export { checkProtocol, engineFiles, migrate, type MigrateOptions, REQUIRED_FUNCTIONS, sourceHash, sqlDir } from './migrate.ts';
export { checkInt, checkName, checkText, checkTimestamp, encodeJson, type JsonValue, PROTOCOL, utf8Bytes } from './profile.ts';
export { PROTOCOL_RANGE } from './sql.ts';
