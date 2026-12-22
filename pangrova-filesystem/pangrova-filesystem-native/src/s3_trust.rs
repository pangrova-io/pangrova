//! Deployment-owned trust shared by the scoped S3 SDK and exact-range clients.
//! Never accept a trust path from a catalog, task, object URI or credential.
use std::io::Read;
use std::path::Path;
use std::sync::OnceLock;

const MAX_BYTES: u64 = 1024 * 1024;
const INVALID: &str = "Invalid Native S3 Worker CA bundle";

#[derive(Clone, Default)]
struct Roots {
    sdk: Vec<object_store::Certificate>,
    http: Vec<reqwest::Certificate>,
}

fn parse(bytes: &[u8]) -> Result<Roots, String> {
    if bytes.is_empty() || bytes.len() as u64 > MAX_BYTES {
        return Err(INVALID.into());
    }
    let sdk = object_store::Certificate::from_pem_bundle(bytes).map_err(|_| INVALID)?;
    let http = reqwest::Certificate::from_pem_bundle(bytes).map_err(|_| INVALID)?;
    if sdk.is_empty() || sdk.len() != http.len() {
        return Err(INVALID.into());
    }
    Ok(Roots { sdk, http })
}

fn load(path: &Path) -> Result<Roots, String> {
    if !path.is_absolute() || path.as_os_str().len() > 4096 || !path.is_file() {
        return Err(INVALID.into());
    }
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .and_then(|file| file.take(MAX_BYTES + 1).read_to_end(&mut bytes))
        .map_err(|_| INVALID)?;
    parse(&bytes)
}

fn roots() -> Result<&'static Roots, String> {
    static ROOTS: OnceLock<Result<Roots, String>> = OnceLock::new();
    ROOTS
        .get_or_init(|| match std::env::var_os("PANGROVA_NATIVE_S3_CA_BUNDLE") {
            Some(path) => load(Path::new(&path)),
            None => Ok(Roots::default()),
        })
        .as_ref()
        .map_err(Clone::clone)
}

/// Initialize trust before applying the explicit endpoint and transport options.
pub fn client_options() -> Result<object_store::ClientOptions, String> {
    let mut options = object_store::ClientOptions::default();
    for root in &roots()?.sdk {
        options = options.with_root_certificate(root.clone());
    }
    Ok(options)
}

pub(crate) fn http_client() -> Result<reqwest::ClientBuilder, String> {
    Ok(reqwest::Client::builder().tls_certs_merge(roots()?.http.clone()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_invalid_deployment_trust() {
        assert!(load(Path::new("tenant/roots.pem")).is_err());
        assert!(parse(&[]).is_err());
        assert!(parse(b"no certificate here").is_err());
        assert!(parse(&vec![0; MAX_BYTES as usize + 1]).is_err());
    }
}
