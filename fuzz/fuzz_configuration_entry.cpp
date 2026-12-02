// DecodeConfigurationEntry on arbitrary payloads; a decoded record must
// round-trip.
#include "common.h"
#include <miniraft/configuration.h>
#include <cstdlib>

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    if (size > 1 << 20) return 0;
    const auto payload = NFuzz::WithChecksum(data, size);
    auto entry = NewHoldedMessage<TLogEntry>(sizeof(TLogEntry) + payload.size());
    entry->Term = 1;
    entry->Flags = TLogEntry::EConfiguration;
    memcpy(entry->Data, payload.data(), payload.size());
    TConfigurationRecord record;
    try {
        record = DecodeConfigurationEntry(entry);
    } catch (const std::exception&) {
        return 0;
    }
    if (!(DecodeConfigurationEntry(EncodeConfigurationEntry(record)) == record)) std::abort();
    return 0;
}
