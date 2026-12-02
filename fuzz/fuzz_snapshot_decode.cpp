// DecodeSnapshot on arbitrary images; a decoded snapshot must round-trip.
#include "common.h"
#include <miniraft/snapshot.h>
#include <cstdlib>

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    const auto bytes = NFuzz::WithChecksum(data, size);
    TSnapshot snapshot;
    try {
        snapshot = DecodeSnapshot(bytes);
    } catch (const std::exception&) {
        return 0;
    }
    const auto encoded = EncodeSnapshot(snapshot);
    if (!(DecodeSnapshot(encoded) == snapshot)) std::abort();
    return 0;
}
