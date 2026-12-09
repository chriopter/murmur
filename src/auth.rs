//! Who may talk to whom: node keys, operator keys, join authorizations and the TLS rules between nodes.
//!
//! Every key is ML-DSA-87 (FIPS 204). A node key is random per machine and kept as its 32-byte seed in a file only
//! its owner may read; it is expanded on load and never copied, derived or written anywhere else. The member list
//! names a node by its key id, the SHA-256 of its public key: 32 bytes, so member records and log entries stay as
//! small as they were with Ed25519. The full public key (2592 bytes) travels only where it is checked: in the TLS
//! certificate of each connection, and in a join request.
//!
//! TLS between nodes is 1.3 only, with ML-KEM-1024 as the one key exchange (no X25519, no hybrid: nothing to fall
//! back to) and ML-DSA-87 certificates. A connection is accepted only from a key in the member list, a removed key
//! (to hand over what it holds), or a joiner whose certificate carries an operator authorization for exactly its
//! key.
//!
//! Joins are authorized by an operator key: it signs "node key K may join mesh M as name N until T". The mesh
//! config pins the SHA-256 of one or more operator public keys. All crypto is aws-lc-rs.
use crate::{Peer, Result, err, refused, synchronized::Store};
use aws_lc_rs::{
    digest::{SHA256, digest},
    signature::{KeyPair as _, ML_DSA_87, ML_DSA_87_SIGNING, PqdsaKeyPair, UnparsedPublicKey},
};
use rcgen::{CertificateParams, CustomExtension, PKCS_ML_DSA_87};
use rustls::{
    ClientConfig, ServerConfig,
    crypto::CryptoProvider,
    pki_types::{CertificateDer, PrivatePkcs8KeyDer},
};
use serde::{Deserialize, Serialize};
use std::{fs, io::Write, os::unix::fs::OpenOptionsExt, path::Path, sync::Arc};
use x509_parser::prelude::FromDer;

/// Bytes of an ML-DSA-87 seed, public key and signature.
pub const SEED_LEN: usize = 32;
pub const PUBLIC_KEY_LEN: usize = 2592;
pub const SIGNATURE_LEN: usize = 4627;
const ML_DSA_87_OID: &str = "2.16.840.1.101.3.4.3.19";
// The certificate extension of a joiner that carries its operator authorization (a private arc under 2.25).
const AUTHORIZATION_OID: &[u64] = &[2, 25, 7385513958136457112, 1];
const AUTHORIZATION_OID_STR: &str = "2.25.7385513958136457112.1";
// Domain separation: an operator signature over a join authorization is never valid as anything else.
const GRANT_CONTEXT: &[u8] = b"murmur join authorization v1\0";
const PEER_CONTEXT: &[u8] = b"murmur member record v1\0";

fn random_seed() -> Result<[u8; SEED_LEN]> {
    let mut seed = [0u8; SEED_LEN];
    aws_lc_rs::rand::fill(&mut seed).map_err(err)?;
    Ok(seed)
}
fn pair_from_seed(seed: &[u8]) -> Result<PqdsaKeyPair> {
    if seed.len() != SEED_LEN {
        return Err(refused(format!(
            "a key file holds the {SEED_LEN}-byte ML-DSA-87 seed, this one has {} bytes (keys of Murmur before ML-DSA \
             are not read: start with an empty data dir and a new key)",
            seed.len()
        )));
    }
    PqdsaKeyPair::from_seed(&ML_DSA_87_SIGNING, seed).map_err(err)
}
fn sign_with(pair: &PqdsaKeyPair, context: &[u8], msg: &[u8]) -> Result<Vec<u8>> {
    let mut signature = vec![0u8; SIGNATURE_LEN];
    let n = pair
        .sign(&[context, msg].concat(), &mut signature)
        .map_err(err)?;
    signature.truncate(n);
    Ok(signature)
}
fn verify_with(public: &[u8], context: &[u8], msg: &[u8], signature: &[u8]) -> bool {
    public.len() == PUBLIC_KEY_LEN
        && UnparsedPublicKey::new(&ML_DSA_87, public)
            .verify(&[context, msg].concat(), signature)
            .is_ok()
}
fn write_new(path: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        fs::create_dir_all(parent)?;
    }
    let mut f = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    f.write_all(bytes)?;
    f.sync_all()
}

/// The key id of a public key: its SHA-256, which names the node in the member list.
pub fn key_id(public: &[u8]) -> Vec<u8> {
    hash(public)
}

// The key pair as rcgen signs a certificate with it (rcgen reads no ML-DSA key from PKCS#8).
struct CertSigner<'a>(&'a PqdsaKeyPair);
impl rcgen::PublicKeyData for CertSigner<'_> {
    fn der_bytes(&self) -> &[u8] {
        self.0.public_key().as_ref()
    }
    fn algorithm(&self) -> &'static rcgen::SignatureAlgorithm {
        &PKCS_ML_DSA_87
    }
}
impl rcgen::SigningKey for CertSigner<'_> {
    fn sign(&self, msg: &[u8]) -> std::result::Result<Vec<u8>, rcgen::Error> {
        let mut signature = vec![0u8; SIGNATURE_LEN];
        let n = self
            .0
            .sign(msg, &mut signature)
            .map_err(|_| rcgen::Error::RingUnspecified)?;
        signature.truncate(n);
        Ok(signature)
    }
}

/// This node's key: the seed file, the key pair and its self-signed certificate.
pub struct Identity {
    pair: PqdsaKeyPair,
    pkcs8: Vec<u8>,
    public: Vec<u8>,
    cert: CertificateDer<'static>,
    // Once set (`guard`), a member this node calls must show it is vouched for (`vouched`), not only its key.
    gate: std::sync::OnceLock<(Store, Trust)>,
}
impl Identity {
    /// Load the node key. It is never created here: `murmur node-key new` (or `create`) makes it on the machine.
    pub fn open(path: &Path) -> Result<Self> {
        // Only its owner may read it, as ssh asks of a private key.
        if let Ok(meta) = fs::metadata(path) {
            use std::os::unix::fs::PermissionsExt;
            let mode = meta.permissions().mode() & 0o777;
            if mode & 0o077 != 0 {
                return Err(refused(format!(
                    "the node key {} may be read by others (mode {mode:o}): only its owner may read it (chmod 600)",
                    path.display()
                )));
            }
        }
        let seed = fs::read(path).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                // No start can succeed without it: refused, not a passing failure.
                refused(format!(
                    "no node key at {}: create one with `murmur node-key new`",
                    path.display()
                ))
            } else {
                e
            }
        })?;
        Self::from_seed(&seed)
    }
    /// Make a new random node key at `path` (only its owner may read it). Fails if a file is there.
    pub fn create(path: &Path) -> Result<Self> {
        let seed = random_seed()?;
        write_new(path, &seed)?;
        Self::from_seed(&seed)
    }
    /// Load the key at `path`, made first if there is none.
    pub fn open_or_create(path: &Path) -> Result<Self> {
        match Self::create(path) {
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Self::open(path),
            other => other,
        }
    }
    pub(crate) fn from_seed(seed: &[u8]) -> Result<Self> {
        Self::build(pair_from_seed(seed)?, None)
    }
    fn build(pair: PqdsaKeyPair, authorization: Option<&Authorization>) -> Result<Self> {
        let pkcs8 = pair.to_pkcs8v1().map_err(err)?.as_ref().to_vec();
        let public = pair.public_key().as_ref().to_vec();
        let key = CertSigner(&pair);
        let mut params = CertificateParams::new(vec!["murmur".into()]).map_err(err)?;
        if let Some(a) = authorization {
            params
                .custom_extensions
                .push(CustomExtension::from_oid_content(
                    AUTHORIZATION_OID,
                    crate::codec::to_vec(a)?,
                ));
        }
        let cert = params.self_signed(&key).map_err(err)?.der().clone();
        Ok(Self {
            pair,
            pkcs8,
            public,
            cert,
            gate: std::sync::OnceLock::new(),
        })
    }
    /// From now on, a member this node calls must be one it knew before operator authorizations were checked, or show
    /// the operator authorization for its key in its certificate (`vouched`).
    pub(crate) fn guard(&self, store: Store, trust: Trust) {
        let _ = self.gate.set((store, trust));
    }
    /// The same key with a certificate that carries an operator authorization: what a joiner shows.
    pub(crate) fn with_authorization(&self, authorization: &Authorization) -> Result<Self> {
        let pair = PqdsaKeyPair::from_pkcs8(&ML_DSA_87_SIGNING, &self.pkcs8).map_err(err)?;
        Self::build(pair, Some(authorization))
    }
    /// The key id: SHA-256 of the public key.
    pub fn key(&self) -> Vec<u8> {
        key_id(&self.public)
    }
    /// The full ML-DSA-87 public key.
    pub fn public_key(&self) -> &[u8] {
        &self.public
    }
    /// Sign any record the way a member record is signed (tests: a record of Murmur 0.1's layout).
    #[cfg(test)]
    pub(crate) fn sign_record<T: Serialize>(&self, record: &T) -> Result<Vec<u8>> {
        sign_with(
            &self.pair,
            PEER_CONTEXT,
            &serde_json::to_vec(record).map_err(err)?,
        )
    }
    /// Sign a member record (a join, an admission).
    pub fn sign(&self, p: &Peer) -> Result<Vec<u8>> {
        sign_with(
            &self.pair,
            PEER_CONTEXT,
            &serde_json::to_vec(p).map_err(err)?,
        )
    }
    pub fn client(&self, key: &[u8]) -> Result<Arc<ClientConfig>> {
        let mut c = ClientConfig::builder_with_provider(provider())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(err)?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(match self.gate.get() {
                Some((store, trust)) => {
                    Verifier::Vouched(key.to_vec(), store.clone(), trust.clone())
                }
                None => Verifier::Pin(key.to_vec()),
            }))
            .with_client_auth_cert(
                vec![self.cert.clone()],
                PrivatePkcs8KeyDer::from(self.pkcs8.clone()).into(),
            )
            .map_err(err)?;
        c.alpn_protocols = vec![b"h2".to_vec()];
        Ok(Arc::new(c))
    }
    pub(crate) fn server(&self, store: Store, trust: Trust) -> Result<Arc<ServerConfig>> {
        let mut c = ServerConfig::builder_with_provider(provider())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(err)?
            .with_client_cert_verifier(Arc::new(Verifier::Members(store, trust)))
            .with_single_cert(
                vec![self.cert.clone()],
                PrivatePkcs8KeyDer::from(self.pkcs8.clone()).into(),
            )
            .map_err(err)?;
        c.alpn_protocols = vec![b"h2".to_vec()];
        Ok(Arc::new(c))
    }
}
/// Whether `signature` is the signature of the key `public` over member record `p`: as this version encodes it, or,
/// for a record Murmur 0.1 could have written (role `auto`, no markers), as that version did (its log's admissions).
pub fn signed(public: &[u8], p: &Peer, signature: &[u8]) -> bool {
    let check = |record: serde_json::Result<Vec<u8>>| {
        record.is_ok_and(|record| verify_with(public, PEER_CONTEXT, &record, signature))
    };
    check(serde_json::to_vec(p)) || p.as_01().is_some_and(|old| check(serde_json::to_vec(&old)))
}

/// TLS 1.3 with ML-KEM-1024 as the only key exchange, from the aws-lc-rs provider.
pub fn provider() -> Arc<CryptoProvider> {
    let mut p = rustls::crypto::aws_lc_rs::default_provider();
    p.kx_groups = vec![rustls::crypto::aws_lc_rs::kx_group::MLKEM1024];
    p.cipher_suites
        .retain(|s| s.version() == &rustls::version::TLS13);
    Arc::new(p)
}

pub fn node_id(key: &[u8]) -> u64 {
    u64::from_be_bytes(hash(key)[..8].try_into().unwrap())
}
pub fn hash(data: &[u8]) -> Vec<u8> {
    digest(&SHA256, data).as_ref().to_vec()
}
pub fn now() -> u64 {
    rustls::pki_types::UnixTime::now().as_secs()
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
/// Bytes from hex (whitespace around it ignored).
pub fn from_hex(text: &str) -> Result<Vec<u8>> {
    let text = text.trim();
    if !text.len().is_multiple_of(2) || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(err("expected hex"));
    }
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).map_err(err))
        .collect()
}
/// A key id as hex, as the CLI prints it and config and authorizations name it.
pub fn key_id_hex(key: &[u8]) -> String {
    hex(key)
}

// The full public key in a certificate, if it is an ML-DSA-87 key.
fn certificate_key(cert: &CertificateDer<'_>) -> Result<Vec<u8>> {
    let (_, cert) =
        x509_parser::certificate::X509Certificate::from_der(cert.as_ref()).map_err(err)?;
    let k = cert.public_key();
    if k.algorithm.algorithm.to_id_string() != ML_DSA_87_OID
        || k.subject_public_key.data.len() != PUBLIC_KEY_LEN
    {
        return Err(err("expected an ML-DSA-87 key"));
    }
    Ok(k.subject_public_key.data.to_vec())
}
/// The key id of the key in a certificate (ML-DSA-87 only).
pub fn public(cert: &CertificateDer<'_>) -> Result<Vec<u8>> {
    certificate_key(cert).map(|k| key_id(&k))
}
// The operator authorization a joiner's certificate carries, if any.
fn certificate_authorization(cert: &CertificateDer<'_>) -> Option<Authorization> {
    let (_, cert) = x509_parser::certificate::X509Certificate::from_der(cert.as_ref()).ok()?;
    let ext = cert
        .extensions()
        .iter()
        .find(|e| e.oid.to_id_string() == AUTHORIZATION_OID_STR)?;
    crate::codec::from_slice(ext.value).ok()
}

/// The operator keys a node trusts for joins, and the mesh it belongs to: from its config.
#[derive(Clone, Debug, Default)]
pub(crate) struct Trust {
    pub mesh: String,
    pub operators: Vec<Vec<u8>>,
}
impl Trust {
    pub fn of(cfg: &crate::Config) -> Result<Self> {
        Ok(Self {
            mesh: cfg.cluster.mesh.clone(),
            operators: cfg
                .cluster
                .operator_keys
                .iter()
                .map(|k| from_hex(k))
                .collect::<Result<_>>()?,
        })
    }
}

/// A member to join through: its address and key id (pinned in TLS by the joiner).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Contact {
    pub addr: String,
    pub key: Vec<u8>,
}
/// What an operator signs: this node key may join this mesh under this name, in this role, until `expires`. For a
/// member already, the same grant (signed later than the one that set its role and markers) replaces them
/// (`Node::apply_grant`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Grant {
    pub mesh: String,
    /// Key id of the node (SHA-256 of its public key).
    pub node: Vec<u8>,
    pub name: String,
    /// Unix seconds; after this, the authorization admits no join and changes no role (it changes nothing else).
    pub expires: u64,
    /// Members the joiner may join through. Signed too: the joiner's config pins the operator key, so the joiner
    /// trusts these members only because the operator named them. Empty in a grant that only changes a role.
    pub via: Vec<Contact>,
    /// Whether the node may become a voter. Recorded in its member record; only a later grant changes it.
    pub role: crate::Role,
    /// Labels for the application (for example `backup`), recorded in the member record as signed; a later grant
    /// replaces them with its own. Sorted, at most 16 of 1 to 32 characters `a-z`, `0-9`, `-`.
    pub markers: Vec<String>,
    /// Unix seconds, when the operator signed it. Of two grants for one member, the one issued later decides its
    /// role: a grant issued no later than the one that set the role changes nothing, so an old one cannot be replayed.
    pub issued: u64,
}
/// A join authorization: a grant, signed by an operator key. Its text form is what `murmur authorize` writes and
/// `murmur join` reads.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Authorization {
    /// The operator's full ML-DSA-87 public key; configs pin its SHA-256.
    pub operator: Vec<u8>,
    /// The grant, encoded (what is signed).
    pub grant: Vec<u8>,
    pub signature: Vec<u8>,
}
impl Authorization {
    pub fn to_text(&self) -> Result<String> {
        use base64::Engine;
        Ok(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(crate::codec::to_vec(self)?))
    }
    pub fn from_text(text: &str) -> Result<Self> {
        use base64::Engine;
        let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(text.trim())
            .map_err(|e| refused(format!("not a join authorization: {e}")))?;
        crate::codec::from_slice(&bytes)
            .map_err(|e| refused(format!("not a join authorization: {e}")))
    }
    /// The grant, if an operator key pinned in `trust` signed it for this mesh. Expiry is not checked here.
    pub(crate) fn verify(&self, trust: &Trust) -> Result<Grant> {
        if !trust.operators.contains(&key_id(&self.operator)) {
            return Err(refused(
                "the join authorization is signed by an operator key this mesh does not trust",
            ));
        }
        if !verify_with(&self.operator, GRANT_CONTEXT, &self.grant, &self.signature) {
            return Err(refused("the join authorization's signature is invalid"));
        }
        let grant: Grant = crate::codec::from_slice(&self.grant).map_err(refused)?;
        if grant.mesh != trust.mesh {
            return Err(refused(format!(
                "the join authorization is for mesh {:?}, this is {:?}",
                grant.mesh, trust.mesh
            )));
        }
        Ok(grant)
    }
    /// The grant, if an operator key pinned in `trust` signed it for this mesh, node key `key` and name `name`.
    /// Expiry is not checked here: a member checks it in the handshake, the leader for a new admission only.
    pub(crate) fn grant_for(&self, trust: &Trust, key: &[u8], name: &str) -> Result<Grant> {
        let grant = self.verify(trust)?;
        if grant.node != key {
            return Err(refused(format!(
                "the join authorization is for node key {}, not {}",
                key_id_hex(&grant.node),
                key_id_hex(key)
            )));
        }
        if grant.name != name {
            return Err(refused(format!(
                "the join authorization is for name {:?}, not {name:?}",
                grant.name
            )));
        }
        Ok(grant)
    }
    /// The grant, if valid for joining node `key` as `name` at `now`.
    #[cfg(test)]
    pub(crate) fn admits(&self, trust: &Trust, key: &[u8], name: &str, now: u64) -> Result<Grant> {
        let grant = self.grant_for(trust, key, name)?;
        if grant.expires <= now {
            return Err(refused("the join authorization has expired"));
        }
        Ok(grant)
    }
    /// What names this authorization in the log: the SHA-256 of all of it.
    pub(crate) fn token(&self) -> Result<Vec<u8>> {
        Ok(hash(&crate::codec::to_vec(self)?))
    }
}

/// An operator key: signs join authorizations. Its seed belongs in the operator's password manager.
pub struct OperatorKey {
    pair: PqdsaKeyPair,
}
impl OperatorKey {
    /// A new random operator key; `seed_hex` is what to keep.
    pub fn generate() -> Result<(Self, String)> {
        let seed = random_seed()?;
        Ok((Self::from_seed(&seed)?, hex(&seed)))
    }
    pub fn from_seed(seed: &[u8]) -> Result<Self> {
        Ok(Self {
            pair: pair_from_seed(seed)?,
        })
    }
    /// From the text of an operator key file (the seed in hex).
    pub fn from_text(text: &str) -> Result<Self> {
        Self::from_seed(
            &from_hex(text).map_err(|_| err("an operator key file holds the seed in hex"))?,
        )
    }
    pub fn public_key(&self) -> Vec<u8> {
        self.pair.public_key().as_ref().to_vec()
    }
    /// What a mesh config pins: the SHA-256 of the public key, in hex.
    pub fn pin(&self) -> String {
        hex(&key_id(&self.public_key()))
    }
    pub fn authorize(&self, grant: &Grant) -> Result<Authorization> {
        let encoded = crate::codec::to_vec(grant)?;
        Ok(Authorization {
            operator: self.public_key(),
            signature: sign_with(&self.pair, GRANT_CONTEXT, &encoded)?,
            grant: encoded,
        })
    }
}
/// Make a new node key at `path` (the seed, only its owner may read it); returns its key id in hex.
pub fn new_node_key(path: &Path) -> Result<String> {
    Ok(hex(&Identity::create(path)?.key()))
}
/// The key id (hex) of the node key at `path`: what `murmur authorize --node-pub` takes.
pub fn node_key_id(path: &Path) -> Result<String> {
    Ok(hex(&Identity::open(path)?.key()))
}
/// Write a new operator key file (the seed in hex, only its owner may read it); returns the pin.
pub fn new_operator_key(path: &Path) -> Result<String> {
    let (key, seed) = OperatorKey::generate()?;
    write_new(path, format!("{seed}\n").as_bytes())?;
    Ok(key.pin())
}

enum Verifier {
    // A client pins the key id of the member it calls (a joiner, the members its grant names).
    Pin(Vec<u8>),
    // A member pins the key id of the member it calls, which must be vouched for (`vouched`).
    Vouched(Vec<u8>, Store, Trust),
    // A member accepts members and removed members (to hand over) that are vouched for, and authorized joiners.
    Members(Store, Trust),
}

/// Whether a member (or removed member) with key id `key` shows that the operator let it in: its certificate carries
/// an operator authorization pinned here, for this mesh, its key and, if it is a member, its name. Expiry does not
/// count: it bounds when a join may happen, not how long a member stays. The member list itself is what the leader
/// logged, and the log is the leader's word alone: without this, a member that leads (or lies about leading) could
/// admit any key, and the others would take it. With `verify = "warn"` one without is taken, logged and counted.
fn vouched(store: &Store, trust: &Trust, cert: &CertificateDer<'_>, key: &[u8]) -> bool {
    let roster = store.roster();
    let name = roster
        .peers
        .values()
        .find(|p| p.key == key)
        .map(|p| p.name.clone());
    let shown = certificate_authorization(cert).map(|a| a.verify(trust));
    let why = match shown {
        Some(Ok(g)) if g.node == key && name.as_ref().is_none_or(|name| g.name == *name) => {
            return true;
        }
        Some(Ok(_)) => "shows an operator authorization for another key or name",
        Some(Err(_)) => {
            "shows an operator authorization not signed by an operator key pinned here for this mesh"
        }
        None => "shows no operator authorization",
    };
    !store.verify.refuses(format_args!(
        "member {} ({}) {why}",
        name.as_deref()
            .unwrap_or("removed or not in the member list"),
        hex(key)
    ))
}
impl std::fmt::Debug for Verifier {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("ML-DSA-87 verifier")
    }
}
use rustls::{
    CertificateError, DigitallySignedStruct, DistinguishedName, PeerIncompatible, SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    crypto::verify_tls13_signature,
    pki_types::{ServerName, UnixTime},
    server::danger::{ClientCertVerified, ClientCertVerifier},
};
macro_rules! signature_verification {
    () => {
        fn verify_tls12_signature(
            &self,
            _message: &[u8],
            _cert: &CertificateDer<'_>,
            _dss: &DigitallySignedStruct,
        ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
            Err(rustls::Error::PeerIncompatible(
                PeerIncompatible::Tls13RequiredForQuic,
            ))
        }

        fn verify_tls13_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
            if dss.scheme != SignatureScheme::ML_DSA_87 {
                return Err(rustls::Error::PeerMisbehaved(
                    rustls::PeerMisbehaved::SignedHandshakeWithUnadvertisedSigScheme,
                ));
            }
            verify_tls13_signature(
                message,
                cert,
                dss,
                &rustls::crypto::aws_lc_rs::default_provider().signature_verification_algorithms,
            )
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            vec![SignatureScheme::ML_DSA_87]
        }
    };
}
impl ServerCertVerifier for Verifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        let key = public(end_entity)
            .map_err(|_| rustls::Error::InvalidCertificate(CertificateError::BadEncoding))?;
        let accepted = match self {
            Self::Pin(k) => *k == key,
            Self::Vouched(k, store, trust) => *k == key && vouched(store, trust, end_entity, &key),
            Self::Members(..) => false,
        };
        if !accepted {
            return Err(rustls::Error::InvalidCertificate(
                CertificateError::ApplicationVerificationFailure,
            ));
        }
        Ok(ServerCertVerified::assertion())
    }

    signature_verification!();
}

impl Verifier {
    fn accepts_client(&self, end_entity: &CertificateDer<'_>, now: u64) -> bool {
        let Self::Members(store, trust) = self else {
            return false;
        };
        let Ok(key) = public(end_entity) else {
            return false;
        };
        let r = store.roster();
        if r.peers.values().any(|p| p.key == key) || r.removed.contains(&key) {
            return vouched(store, trust, end_entity, &key);
        }
        // A joiner: an operator authorized exactly this key, and it was never a member. The name is checked when
        // it asks to join.
        certificate_authorization(end_entity).is_some_and(|a| {
            a.verify(trust)
                .is_ok_and(|g| g.node == key && g.expires > now)
        })
    }
}
impl ClientCertVerifier for Verifier {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> std::result::Result<ClientCertVerified, rustls::Error> {
        if !self.accepts_client(end_entity, now.as_secs()) {
            return Err(rustls::Error::InvalidCertificate(
                CertificateError::ApplicationVerificationFailure,
            ));
        }
        Ok(ClientCertVerified::assertion())
    }

    signature_verification!();
}

#[cfg(test)]
pub(crate) mod testing {
    use super::*;
    /// The operator key of the tests; the example config pins it.
    pub fn operator() -> &'static OperatorKey {
        static KEY: std::sync::OnceLock<OperatorKey> = std::sync::OnceLock::new();
        KEY.get_or_init(|| OperatorKey::from_seed(&[7u8; SEED_LEN]).unwrap())
    }
    /// Its pin, as a config holds it.
    pub fn pin() -> String {
        hex(&key_id(&operator().public_key()))
    }
    pub fn trust() -> Trust {
        Trust {
            mesh: "example".into(),
            operators: vec![key_id(&operator().public_key())],
        }
    }
}

#[cfg(test)]
fn test_store() -> (tempfile::TempDir, Store) {
    use rusqlite::Connection;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("app.db");
    let app = Connection::open(&path).unwrap();
    let store = Store::init_at(path, Connection::open_in_memory().unwrap(), app).unwrap();
    (dir, store)
}

#[test]
fn a_member_accepts_only_member_keys_and_authorized_joiners_before_expiry() {
    let (_dir, store) = test_store();
    let member = Identity::from_seed(&[1; SEED_LEN]).unwrap();
    let joiner = Identity::from_seed(&[2; SEED_LEN]).unwrap();
    let stranger = Identity::from_seed(&[3; SEED_LEN]).unwrap();
    let mut roster = crate::synchronized::Roster::default();
    roster.peers.insert(
        node_id(&member.key()),
        Peer {
            zone: String::new(),
            id: node_id(&member.key()),
            name: "m".into(),
            addr: "127.0.0.1:1".parse().unwrap(),
            key: member.key(),
            role: Default::default(),
            markers: Vec::new(),
        },
    );
    store.seed(roster, None).unwrap();
    let grant = |node: Vec<u8>, expires| Grant {
        mesh: "example".into(),
        node,
        name: "j".into(),
        expires,
        via: vec![],
        role: Default::default(),
        markers: Vec::new(),
        issued: 0,
    };
    let authorized = joiner
        .with_authorization(
            &testing::operator()
                .authorize(&grant(joiner.key(), 100))
                .unwrap(),
        )
        .unwrap();
    // An authorization for another key, shown by the stranger.
    let borrowed = stranger
        .with_authorization(
            &testing::operator()
                .authorize(&grant(joiner.key(), 100))
                .unwrap(),
        )
        .unwrap();
    // Signed by a key the mesh does not pin.
    let other = OperatorKey::from_seed(&[9; SEED_LEN]).unwrap();
    let unpinned = stranger
        .with_authorization(&other.authorize(&grant(stranger.key(), 100)).unwrap())
        .unwrap();
    let verifier = Verifier::Members(store.clone(), testing::trust());
    let at = |id: &Identity, t| {
        verifier
            .verify_client_cert(
                &id.cert,
                &[],
                UnixTime::since_unix_epoch(std::time::Duration::from_secs(t)),
            )
            .is_ok()
    };
    assert!(at(&member, 1_000_000));
    assert!(at(&authorized, 99));
    assert!(
        !at(&authorized, 100),
        "an expired authorization still admits"
    );
    assert!(
        !at(&joiner, 99),
        "a joiner without authorization was accepted"
    );
    assert!(
        !at(&borrowed, 99),
        "an authorization for another key was accepted"
    );
    assert!(
        !at(&unpinned, 99),
        "an operator key the mesh does not pin was trusted"
    );
    assert!(!at(&stranger, 99));
}

#[test]
fn keys_and_signatures_have_the_ml_dsa_87_sizes() {
    let id = Identity::from_seed(&[5; SEED_LEN]).unwrap();
    assert_eq!(id.public_key().len(), PUBLIC_KEY_LEN);
    assert_eq!(id.key().len(), 32);
    assert_eq!(public(&id.cert).unwrap(), id.key());
    let p = Peer {
        zone: String::new(),
        id: node_id(&id.key()),
        name: "n".into(),
        addr: "127.0.0.1:1".parse().unwrap(),
        key: id.key(),
        role: Default::default(),
        markers: Vec::new(),
    };
    let s = id.sign(&p).unwrap();
    assert_eq!(s.len(), SIGNATURE_LEN);
    assert!(signed(id.public_key(), &p, &s));
    let mut q = p.clone();
    q.name = "m".into();
    assert!(!signed(id.public_key(), &q, &s));
    // The same seed is the same key; the file holds the seed only.
    assert_eq!(Identity::from_seed(&[5; SEED_LEN]).unwrap().key(), id.key());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node.key");
    let made = Identity::create(&path).unwrap();
    assert_eq!(fs::read(&path).unwrap().len(), SEED_LEN);
    use std::os::unix::fs::PermissionsExt;
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(Identity::open(&path).unwrap().key(), made.key());
    assert!(
        Identity::create(&path).is_err(),
        "a key was made over another"
    );
    // Readable by others: refused until it is the owner's alone again.
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(
        Identity::open(&path).err().unwrap().kind(),
        std::io::ErrorKind::PermissionDenied
    );
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    assert!(Identity::open(&path).is_ok());
    // An Ed25519 PKCS#8 file of Murmur before is refused, not taken.
    fs::write(dir.path().join("old.key"), [0u8; 83]).unwrap();
    fs::set_permissions(
        dir.path().join("old.key"),
        fs::Permissions::from_mode(0o600),
    )
    .unwrap();
    let old = Identity::open(&dir.path().join("old.key")).err().unwrap();
    assert_eq!(old.kind(), std::io::ErrorKind::PermissionDenied);
    // Sizes on the wire: a join certificate carries the authorization too.
    let a = testing::operator()
        .authorize(&Grant {
            mesh: "example".into(),
            node: id.key(),
            name: "n".into(),
            expires: 1,
            via: vec![Contact {
                addr: "fra-1.example.net:7400".into(),
                key: vec![0; 32],
            }],
            role: Default::default(),
            markers: Vec::new(),
            issued: 0,
        })
        .unwrap();
    let text = a.to_text().unwrap();
    assert_eq!(Authorization::from_text(&text).unwrap(), a);
    let joining = id.with_authorization(&a).unwrap();
    eprintln!(
        "sizes: certificate {} B, with authorization {} B, authorization text {} B",
        id.cert.len(),
        joining.cert.len(),
        text.len()
    );
    assert!(joining.cert.len() < 16 * 1024);
}

#[test]
fn an_authorization_admits_only_its_key_name_and_mesh_before_expiry() {
    let key = vec![1u8; 32];
    let a = testing::operator()
        .authorize(&Grant {
            mesh: "example".into(),
            node: key.clone(),
            name: "n".into(),
            expires: 100,
            via: vec![],
            role: Default::default(),
            markers: Vec::new(),
            issued: 0,
        })
        .unwrap();
    let t = testing::trust();
    assert!(a.admits(&t, &key, "n", 99).is_ok());
    assert!(a.admits(&t, &key, "n", 100).is_err());
    assert!(a.admits(&t, &[2u8; 32], "n", 99).is_err());
    assert!(a.admits(&t, &key, "m", 99).is_err());
    let other_mesh = Trust {
        mesh: "other".into(),
        ..t.clone()
    };
    assert!(a.admits(&other_mesh, &key, "n", 99).is_err());
    let mut forged = a.clone();
    forged.grant = crate::codec::to_vec(&Grant {
        mesh: "example".into(),
        node: key.clone(),
        name: "n".into(),
        expires: u64::MAX,
        via: vec![],
        role: Default::default(),
        markers: Vec::new(),
        issued: 0,
    })
    .unwrap();
    assert!(
        forged.admits(&t, &key, "n", 99).is_err(),
        "a changed grant kept its signature"
    );
    // A rotated operator key: the old pin gone, the new one there.
    let new = OperatorKey::from_seed(&[8; SEED_LEN]).unwrap();
    let rotated = Trust {
        mesh: "example".into(),
        operators: vec![key_id(&new.public_key())],
    };
    assert!(a.admits(&rotated, &key, "n", 99).is_err());
    let b = new
        .authorize(&Grant {
            mesh: "example".into(),
            node: key.clone(),
            name: "n".into(),
            expires: 100,
            via: vec![],
            role: Default::default(),
            markers: Vec::new(),
            issued: 0,
        })
        .unwrap();
    assert!(b.admits(&rotated, &key, "n", 99).is_ok());
}

// What a client of these key exchange groups gets from a member: the server's view of the handshake (the group it
// agreed on), or why it failed.
#[cfg(test)]
async fn handshake(
    server: &Identity,
    store: Store,
    client: &Identity,
    groups: Vec<&'static dyn rustls::crypto::SupportedKxGroup>,
) -> (
    std::result::Result<rustls::NamedGroup, String>,
    std::result::Result<(), String>,
) {
    let acceptor = tokio_rustls::TlsAcceptor::from(server.server(store, testing::trust()).unwrap());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut stream = acceptor.accept(tcp).await.map_err(|e| e.to_string())?;
        use tokio::io::AsyncWriteExt;
        let group = stream
            .get_ref()
            .1
            .negotiated_key_exchange_group()
            .map(|g| g.name());
        let version = stream.get_ref().1.protocol_version();
        let _ = stream.write_all(b"x").await;
        assert_eq!(version, Some(rustls::ProtocolVersion::TLSv1_3));
        group.ok_or_else(|| "no group".to_string())
    });
    let mut provider = (*provider()).clone();
    provider.kx_groups = groups;
    let mut config = ClientConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(Verifier::Pin(server.key())))
        .with_client_auth_cert(
            vec![client.cert.clone()],
            PrivatePkcs8KeyDer::from(client.pkcs8.clone()).into(),
        )
        .unwrap();
    config.alpn_protocols = vec![b"h2".to_vec()];
    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    let connected = async {
        let mut stream = tokio_rustls::TlsConnector::from(Arc::new(config))
            .connect(
                rustls::pki_types::ServerName::try_from("murmur").unwrap(),
                tcp,
            )
            .await
            .map_err(|e| e.to_string())?;
        // A refused client certificate shows only on the first read.
        use tokio::io::AsyncReadExt;
        let mut byte = [0u8; 1];
        stream
            .read_exact(&mut byte)
            .await
            .map_err(|e| e.to_string())?;
        Ok(())
    };
    let client = tokio::time::timeout(std::time::Duration::from_secs(10), connected)
        .await
        .unwrap_or_else(|_| Err("timed out".into()));
    let server = accepted.await.unwrap();
    (server, client)
}

#[tokio::test]
async fn nodes_speak_only_tls_1_3_with_ml_kem_1024_and_ml_dsa_87_member_keys() {
    use rustls::crypto::aws_lc_rs::kx_group;
    let (_dir, store) = test_store();
    let server = Identity::from_seed(&[1; SEED_LEN]).unwrap();
    let member = Identity::from_seed(&[2; SEED_LEN]).unwrap();
    let stranger = Identity::from_seed(&[3; SEED_LEN]).unwrap();
    let mut roster = crate::synchronized::Roster::default();
    for (id, name) in [(&server, "s"), (&member, "m")] {
        roster.register(Peer {
            zone: String::new(),
            id: node_id(&id.key()),
            name: name.into(),
            addr: format!("127.0.0.{}:1", name.len()).parse().unwrap(),
            key: id.key(),
            role: Default::default(),
            markers: Vec::new(),
        });
    }
    store.seed(roster, None).unwrap();
    // A member, as Murmur's own client offers: ML-KEM-1024 and nothing else, agreed.
    let (server_side, client_side) = handshake(
        &server,
        store.clone(),
        &member,
        provider().kx_groups.clone(),
    )
    .await;
    assert_eq!(server_side, Ok(rustls::NamedGroup::MLKEM1024));
    assert_eq!(client_side, Ok(()));
    assert_eq!(provider().kx_groups.len(), 1);
    // A client that offers more still gets ML-KEM-1024: there is nothing else to agree on.
    let (server_side, _) = handshake(
        &server,
        store.clone(),
        &member,
        vec![
            kx_group::X25519,
            kx_group::X25519MLKEM768,
            kx_group::MLKEM1024,
        ],
    )
    .await;
    assert_eq!(server_side, Ok(rustls::NamedGroup::MLKEM1024));
    // Only X25519, only the hybrid, only ML-KEM-768: refused, nothing to fall back to.
    for groups in [
        vec![kx_group::X25519],
        vec![kx_group::X25519MLKEM768],
        vec![kx_group::MLKEM768, kx_group::SECP384R1],
    ] {
        let names: Vec<_> = groups.iter().map(|g| g.name()).collect();
        let (server_side, client_side) = handshake(&server, store.clone(), &member, groups).await;
        assert!(
            server_side.is_err() && client_side.is_err(),
            "{names:?} was spoken"
        );
    }
    // An ML-DSA-87 key that is no member, without an authorization: refused.
    let (server_side, client_side) = handshake(
        &server,
        store.clone(),
        &stranger,
        provider().kx_groups.clone(),
    )
    .await;
    assert!(server_side.is_err(), "a key that is no member was accepted");
    assert!(client_side.is_err());
    // A client pinned to another key does not take the member's certificate.
    let verifier = Verifier::Pin(stranger.key());
    assert!(
        verifier
            .verify_server_cert(
                &server.cert,
                &[],
                &rustls::pki_types::ServerName::try_from("murmur").unwrap(),
                &[],
                UnixTime::now()
            )
            .is_err()
    );
    // Only ML-DSA-87 signatures are offered or taken in the handshake.
    assert_eq!(
        ServerCertVerifier::supported_verify_schemes(&verifier),
        vec![SignatureScheme::ML_DSA_87]
    );
}

#[test]
fn an_ed25519_certificate_is_no_node_key() {
    let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
    let cert = CertificateParams::new(vec!["murmur".into()])
        .unwrap()
        .self_signed(&key)
        .unwrap();
    assert!(public(cert.der()).is_err());
}

// What one handshake between members costs: bytes each way (through a counting relay) and time, member to member,
// and for a joiner whose certificate carries the authorization.
#[tokio::test]
async fn what_a_handshake_costs() {
    let (_dir, store) = test_store();
    let server = Identity::from_seed(&[1; SEED_LEN]).unwrap();
    let member = Identity::from_seed(&[2; SEED_LEN]).unwrap();
    let joiner = Identity::from_seed(&[3; SEED_LEN])
        .unwrap()
        .with_authorization(
            &testing::operator()
                .authorize(&Grant {
                    mesh: "example".into(),
                    node: key_id(&Identity::from_seed(&[3; SEED_LEN]).unwrap().public),
                    name: "j".into(),
                    expires: u64::MAX,
                    via: vec![Contact {
                        addr: "fra-1.example.net:7400".into(),
                        key: vec![0; 32],
                    }],
                    role: Default::default(),
                    markers: Vec::new(),
                    issued: 0,
                })
                .unwrap(),
        )
        .unwrap();
    let mut roster = crate::synchronized::Roster::default();
    for (id, name) in [(&server, "s"), (&member, "m")] {
        roster.register(Peer {
            zone: String::new(),
            id: node_id(&id.key()),
            name: name.into(),
            addr: format!("127.0.0.{}:1", name.len()).parse().unwrap(),
            key: id.key(),
            role: Default::default(),
            markers: Vec::new(),
        });
    }
    store.seed(roster, None).unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(server.server(store, testing::trust()).unwrap());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (tcp, _) = listener.accept().await.unwrap();
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                if let Ok(mut s) = acceptor.accept(tcp).await {
                    use tokio::io::AsyncWriteExt;
                    let _ = s.write_all(b"x").await;
                    let _ = s.shutdown().await;
                }
            });
        }
    });
    // A relay that counts what passes: (client to server, server to client).
    let relay = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay.local_addr().unwrap();
    let (counts, mut counted) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            let (mut inbound, _) = relay.accept().await.unwrap();
            let counts = counts.clone();
            tokio::spawn(async move {
                let mut outbound = tokio::net::TcpStream::connect(addr).await.unwrap();
                let moved = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                let _ = counts.send(moved.unwrap_or((0, 0)));
            });
        }
    });
    for (who, client) in [("member", &member), ("joiner", &joiner)] {
        let config = client.client(&server.key()).unwrap();
        let rounds = 20;
        let mut full = None;
        let mut started = std::time::Instant::now();
        let mut bytes = (0, 0);
        for round in 0..=rounds {
            if round == 1 {
                started = std::time::Instant::now();
            }
            let first = std::time::Instant::now();
            let tcp = tokio::net::TcpStream::connect(relay_addr).await.unwrap();
            let mut s = tokio_rustls::TlsConnector::from(config.clone())
                .connect(
                    rustls::pki_types::ServerName::try_from("murmur").unwrap(),
                    tcp,
                )
                .await
                .unwrap();
            use tokio::io::AsyncReadExt;
            let mut rest = Vec::new();
            let _ = s.read_to_end(&mut rest).await;
            drop(s);
            bytes = counted.recv().await.unwrap();
            if round == 0 {
                full = Some((bytes, first.elapsed()));
            }
        }
        // The first is a full handshake; the client then resumes with a ticket (PSK with an ML-KEM-1024 share, no
        // certificates), as members that reconnect do.
        let (full_bytes, full_time) = full.unwrap();
        let each = started.elapsed() / rounds;
        eprintln!(
            "handshake ({who}): full {} B client to server, {} B server to client, {full_time:?}; \
             resumed {} B / {} B, {each:?} each (this build)",
            full_bytes.0, full_bytes.1, bytes.0, bytes.1
        );
        assert!(full_bytes.0 < 48 * 1024 && full_bytes.1 < 48 * 1024);
        assert!(
            full_bytes.1 > 7 * 1024,
            "the server's certificate did not travel: {full_bytes:?}"
        );
    }
}
