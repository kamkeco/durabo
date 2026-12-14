import ael
import ael.ref
import ael.impl

ael.Interface("encryption") {
    title = "Stored application value envelopes"
    statement = "Use bare JSON or exactly $codec and data. An id matches ^[a-z0-9][a-z0-9._-]{0,62}/[1-9][0-9]{0,8}$. Escape plain top-level $codec collisions under plain/1. Decode exactly one layer in order of envelope shape, id validity, plain/1, supported codec, unknown codec. Next consider bare encryption, then plaintext. Errors and SDK control records stay plain."
    mechanism = "format"
    compatibility = "Protocol 1. Persist ripresa/1 and plain/1. Old keys must remain readable while histories use them. Changing format requires a new id."
    description = "Encrypt payloads, messages, schedule payloads, results and successful step or transaction values. The envelope has exactly encrypted = ripresa/1, key = [A-Za-z0-9._:-]{1,64}, data = padded standard base64. Encrypt compact UTF-8 JSON using AES-256-GCM-SIV with a 12-byte nonce and 16-byte tag last. Authenticate ASCII ripresa/1 followed by NUL and the clear key id. Store nonce before ciphertext and tag."
}

impl.Bind(ref.interface("encryption")) {
    code = [
        impl.symbol("Codec::open", file="sdk/python/src/ripresa/_encryption.py")
        impl.symbol("Codec::seal", file="sdk/python/src/ripresa/_encryption.py")
        impl.symbol("escaped", file="sdk/python/src/ripresa/_encryption.py")
        impl.symbol("unwrapped", file="sdk/python/src/ripresa/_encryption.py")
        impl.symbol("AesGcmSiv::encrypt", file="sdk/python/src/ripresa/encryption.py")
        impl.symbol("AesGcmSiv::decrypt", file="sdk/python/src/ripresa/encryption.py")
        impl.symbol("_bound", file="sdk/python/src/ripresa/encryption.py")
    ]
    verified_by = [
        impl.file("conformance/vectors/codec-envelopes.json")
        impl.file("e2e/tests/sdk-python/codec-envelopes.e2e.ts")
        impl.file("e2e/tests/sdk-python/encryption.e2e.ts")
    ]
}

ael.Config(ref.component("python"), "encrypted_values") {
    title = "Application key policy"
    statement = "Optional key provider with a current key and readable old ids. During rollout allow plaintext explicitly. The engine sees sizes, keys, addressing metadata, timing, headers and errors. A database writer can relocate ciphertext between rows."
    values = ["off", "encrypted", "mixed"]
    default = "off"
}

impl.Bind(ref.component("python").config("encrypted_values")) {
    code = [impl.symbol("Codec", file="sdk/python/src/ripresa/_encryption.py")]
    verified_by = [impl.file("e2e/tests/sdk-python/encryption.e2e.ts")]
}

ael.Invariant("decode_once") {
    title = "Never reinterpret user data as a second envelope"
    statement = "A plain/1 result is plain even if it resembles ciphertext. Never inspect decrypted plaintext for another codec. Reject malformed or unknown codec ids without including data in diagnostics. Reserve a string encrypted marker beginning ripresa/ on writes."
    category = "safety"
    scope = [ref.component("python")]
}

impl.Bind(ref.invariant("decode_once")) {
    verified_by = [
        impl.file("conformance/vectors/codec-envelopes.json")
        impl.file("e2e/tests/sdk-python/codec-envelopes.e2e.ts")
        impl.file("e2e/tests/sdk-python/encryption.e2e.ts")
    ]
}

ael.Invariant("keys") {
    title = "Authenticate the envelope and retain old keys"
    statement = "Select the decryption key by id, verify authenticity and exact JSON, then check the value profile. Quarantine on unknown keys, invalid ciphertext or disallowed plaintext. Randomize nonces except for equal schedule definitions."
    category = "security"
    scope = [ref.component("python")]
    when = [
        ael.ConfigGate { config = ref.component("python").config("encrypted_values"), any_of = ["mixed", "encrypted"] }
    ]
}

impl.Bind(ref.invariant("keys")) {
    verified_by = [impl.file("e2e/tests/sdk-python/encryption.e2e.ts")]
}

ael.Operation(ref.component("values"), "profile") {
    title = "Validate before issuing calls"
    statement = "Encode supported types, check UTF-8 and jsonb expansion including wrappers, safe numeric inputs, headers, durations, names, nesting and deadlines. Preserve the public mapping on replay. A failed conversion consumes no sequence."
    effects = ["allocates"]
    preserves = [ref.invariant("portable")]
}

impl.Bind(ref.component("values").operation("profile")) {
    code = [
        impl.symbol("check_json", file="sdk/python/src/ripresa/_profile.py")
        impl.symbol("json_size", file="sdk/python/src/ripresa/_profile.py")
        impl.symbol("check_headers", file="sdk/python/src/ripresa/_profile.py")
        impl.symbol("check_name", file="sdk/python/src/ripresa/_profile.py")
        impl.symbol("check_timestamp", file="sdk/python/src/ripresa/_profile.py")
        impl.symbol("duration_ms", file="sdk/python/src/ripresa/_profile.py")
        impl.symbol("encode", file="sdk/python/src/ripresa/_codec.py")
        impl.symbol("decode", file="sdk/python/src/ripresa/_codec.py")
        impl.symbol("parse_datetime", file="sdk/python/src/ripresa/_codec.py")
        impl.file("sdk/python/src/ripresa/_errors.py")
    ]
    verified_by = [
        impl.file("e2e/tests/sdk-python/arguments.e2e.ts")
        impl.file("e2e/tests/sdk-python/boundary.e2e.ts")
        impl.file("e2e/tests/sdk-python/durations.e2e.ts")
        impl.file("e2e/tests/sdk-python/adapters.e2e.ts")
        impl.file("e2e/tests/conformance/boundaries.e2e.ts")
    ]
}

ael.Operation(ref.component("python"), "envelope") {
    title = "Seal and open application values"
    statement = "Check the stored representation including a message outcome or step wrapper against the profile. Encrypted step values have 1048568 bytes before the ok wrapper. Encrypt unescaped JSON directly, use a zero nonce for schedules and random nonces elsewhere. Match envelope keys exactly before reading data."
    effects = ["io"]
    interface = ref.interface("encryption")
    preserves = [ref.invariant("decode_once"), ref.invariant("keys")]
    errors = {
        "undecodable_checkpoint" = "Identify payload or sequence and safe id information. Quarantine a history the worker cannot decode."
    }
}

impl.Bind(ref.component("python").operation("envelope")) {
    code = [
        impl.symbol("Codec::step", file="sdk/python/src/ripresa/_encryption.py")
        impl.symbol("Codec::seal", file="sdk/python/src/ripresa/_encryption.py")
        impl.symbol("Codec::open", file="sdk/python/src/ripresa/_encryption.py")
        impl.symbol("_marked", file="sdk/python/src/ripresa/_encryption.py")
        impl.symbol("_envelope", file="sdk/python/src/ripresa/_encryption.py")
        impl.symbol("AesGcmSiv", file="sdk/python/src/ripresa/encryption.py")
    ]
    verified_by = [
        impl.file("e2e/tests/sdk-python/encryption.e2e.ts")
        impl.file("e2e/tests/sdk-python/codec-envelopes.e2e.ts")
    ]
}

ael.Decision("deterministic_schedule") {
    title = "Permit equality for encrypted schedule definitions"
    statement = "Use GCM-SIV with the fixed schedule nonce, retaining randomized encryption elsewhere."
    rationale = "A constant payload must still compare equal at reconcile. Equality for the same key is observable. Encryption protects the bytes of a value, with no binding to a database row."
    governs = [ref.component("python").operation("envelope")]
    rejected_alternatives = {
        "random_schedule" = "Every reconcile appears to change the definition and can alter progress."
        "recursive_decode" = "A legitimate application value could be misinterpreted as another envelope."
    }
}
