#include "engine/resource/OrdinaryMaintenanceRewrite.h"
#include "lance/LanceOrdinaryRewriteOwner.h"

namespace pangrova::resource {
static_assert(kOrdinaryMaintenanceReadChunkBytes == PANGROVA_LANCE_ORDINARY_REWRITE_CHUNK_BYTES);

std::unique_ptr<OrdinaryMaintenanceRewrite> openLanceOrdinaryMaintenanceRewrite(
    std::string original, std::string accepted, std::vector<std::string> receipts,
    std::string complete, std::string storage, std::string spill) {
  lance::LanceOrdinaryRewriteOwner::Request request;
  lance::LanceOrdinaryRewriteOwner::Storage originalStorage;
  if (!request.ParseFromString(original) || !originalStorage.ParseFromString(storage)) {
    throw std::invalid_argument("Invalid original Native maintenance rewrite metadata");
  }
  return std::make_unique<lance::LanceOrdinaryRewriteOwner>(std::move(request), std::move(accepted), std::move(receipts),
      std::move(complete), std::move(originalStorage), std::move(spill));
}

}  // namespace pangrova::resource
