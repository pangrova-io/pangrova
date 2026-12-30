// SPDX-License-Identifier: Apache-2.0
use super::*;
use meta_protocol::source::file::import::directory::{key, Cell};

/// Change the directory root or disable it in the same batch that retires
/// every previous page. A reader already holds one complete, bounded cut.
pub(super) fn remove(s: &mut Selected<'_, '_>, stage: &[u8; 16]) -> io::Result<Vec<Vec<u8>>> {
    let k = key(s.generation, stage, None).map_err(err)?;
    let Some(raw) = s.source(k.clone())? else {
        return Ok(Vec::new());
    };
    let SourceCell::FileDirectory(c) = raw else {
        return Err(err("directory header changed kind"));
    };
    let Cell::Head(h) = *c else {
        return Err(err("invalid directory header"));
    };
    let mut keys = vec![k];
    for (pending, n) in [
        (false, h.ready.map_or(0, |v| v.pages)),
        (true, h.scan.map_or(0, |v| v.pages)),
    ] {
        for i in 0..n {
            let k = key(s.generation, stage, Some((pending, i))).map_err(err)?;
            let page = s.source(k.clone())?;
            if s.exhausted {
                return Ok(Vec::new());
            }
            if !matches!(page, Some(SourceCell::FileDirectory(_))) {
                return Err(err("missing directory page"));
            }
            keys.push(k);
        }
    }
    Ok(keys)
}
