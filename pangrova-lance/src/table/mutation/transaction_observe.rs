//! Independent exact read of one official final manifest and matching external
//! transaction sidecar. No operation-specific eligibility, owner or publication.
use super::*;
use lance_table::{format::pb, transaction::Transaction};
use prost::Message;

pub(super) async fn read_exact_bytes(object: &ExactObject, budget: u64, digest: [u8; 32]) -> Result<Vec<u8>> {
    if object.size() == 0 || object.size() > budget {
        return Err(invalid("SDK observation object exceeds its metadata grant"));
    }
    let size = usize::try_from(object.size()).map_err(|_| invalid("SDK metadata size"))?;
    let mut bytes = Vec::new();
    bytes.try_reserve_exact(size).map_err(|_| invalid("SDK metadata allocation"))?;
    let mut stream = object.stream_range(0..object.size(), 64 * 1024).await?;
    while let Some(chunk) = stream.try_next().await? {
        if bytes.len().checked_add(chunk.len()).is_none_or(|length| length > size) {
            return Err(invalid("SDK observation differs from its admitted exact size"));
        }
        bytes.extend_from_slice(&chunk);
    }
    if bytes.len() != size || <[u8; 32]>::from(Sha256::digest(&bytes)) != digest {
        return Err(invalid("SDK observation differs from its admitted exact digest"));
    }
    Ok(bytes)
}

pub(super) async fn reopen_exact_transaction_artifacts(
    candidate_object: &ExactObject, candidate_hash: [u8; 32],
    transaction_object: &ExactObject, transaction_hash: [u8; 32], metadata_budget: u64,
) -> Result<(Manifest, Transaction)> {
    let total = candidate_object.size().checked_add(transaction_object.size())
        .filter(|size| candidate_object.size() > 0 && *size <= metadata_budget)
        .ok_or_else(|| invalid("Observed SDK artifacts exceed their original byte grant"))?;
    let transaction_bytes = read_exact_bytes(transaction_object, total, transaction_hash).await?;
    let sidecar = pb::Transaction::decode(transaction_bytes.as_slice())
        .map_err(|error| invalid(error.to_string()))?;
    let transaction = Transaction::try_from(sidecar.clone())?;
    let mut hash = Sha256::new();
    let mut chunks = candidate_object.stream_range(0..candidate_object.size(), 64 * 1024).await?;
    while let Some(chunk) = chunks.try_next().await? { hash.update(chunk); }
    if <[u8; 32]>::from(hash.finalize()) != candidate_hash {
        return Err(invalid("Observed candidate differs from its exact immutable digest"));
    }
    let sdk = crate::storage::sdk::scoped_lance_store(Arc::new(
        ExactReadOnlyStore::new(candidate_object.clone(), metadata_budget)));
    let actual = read_manifest(&sdk, candidate_object.location(), Some(candidate_object.size())).await?;
    let position = actual.transaction_section
        .filter(|position| (*position as u64) < candidate_object.size())
        .ok_or_else(|| invalid("Observed candidate lacks its original inline SDK transaction"))?;
    let reader = sdk.open_with_size(candidate_object.location(),
        usize::try_from(candidate_object.size()).map_err(|_| invalid("Observed candidate size"))?).await?;
    let embedded: pb::Transaction = lance_io::utils::read_message(reader.as_ref(), position).await?;
    if embedded != sidecar {
        return Err(invalid("Observed embedded transaction differs from original exact sidecar"));
    }
    Ok((actual, transaction))
}
