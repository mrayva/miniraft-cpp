// Helpers shared by the libFuzzer targets.
#pragma once
#include <miniraft/snapshot_codec.h>
#include <cstdint>
#include <cstring>
#include <string>

namespace NFuzz {

// Fuzz input becomes an image whose trailing CRC32 covers the rest, so most
// mutations reach the parser instead of failing the checksum.
inline std::string WithChecksum(const uint8_t* data, size_t size) {
    std::string bytes(reinterpret_cast<const char*>(data), size);
    if (bytes.size() < 4) return bytes;
    const auto crc = NSnapshotCodec::Checksum(std::string_view(bytes).substr(0, bytes.size() - 4));
    for (int i = 0; i < 4; ++i) bytes[bytes.size() - 4 + i] = char(crc >> (8 * i));
    return bytes;
}

} // namespace NFuzz
