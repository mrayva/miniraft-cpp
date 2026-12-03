#pragma once
#include "snapshot.h"
#include <array>
#include <stdexcept>

namespace NSnapshotCodec {
inline constexpr auto Crc32Table = [] {
    std::array<uint32_t, 256> table{};
    for (uint32_t i = 0; i < table.size(); ++i) {
        auto crc = i;
        for (int bit = 0; bit < 8; ++bit)
            crc = (crc >> 1) ^ (0xedb88320u & (0u - (crc & 1u)));
        table[i] = crc;
    }
    return table;
}();
// Slicing-by-8 tables: Crc32Slices[k][b] is the CRC state contribution of
// byte b followed by k zero bytes; Crc32Slices[0] is Crc32Table.
inline constexpr auto Crc32Slices = [] {
    std::array<std::array<uint32_t, 256>, 8> slices{};
    slices[0] = Crc32Table;
    for (size_t k = 1; k < slices.size(); ++k)
        for (size_t b = 0; b < 256; ++b)
            slices[k][b] = (slices[k - 1][b] >> 8) ^ Crc32Table[slices[k - 1][b] & 0xffu];
    return slices;
}();

inline void Append(std::string& out, std::string_view part) {
    if (out.size() > TSnapshot::MaxBytes || part.size() > TSnapshot::MaxBytes - out.size())
        throw std::runtime_error("Snapshot exceeds size limit");
    out.append(part);
}
inline void Put(std::string& out, uint64_t value, unsigned width) {
    for (unsigned i = 0; i < width; ++i) {
        const char byte = char(value >> (8 * i));
        Append(out, std::string_view(&byte, 1));
    }
}
struct TReader {
    std::string_view Input;
    std::string_view Read(size_t length) {
        if (length > Input.size()) throw std::runtime_error("Truncated snapshot");
        const auto result = Input.substr(0, length);
        Input.remove_prefix(length);
        return result;
    }
    uint64_t Take(unsigned width) {
        const auto bytes = Read(width);
        uint64_t value = 0;
        for (unsigned i = 0; i < width; ++i) value |= uint64_t(uint8_t(bytes[i])) << (8 * i);
        return value;
    }
};
struct TChecksum {
    uint32_t State = UINT32_MAX;
    void Update(std::string_view bytes) {
        Update(reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size());
    }
    // Eight bytes per step (slicing-by-8), the same CRC as the byte-wise
    // table loop used for the tail. Bytes are combined explicitly, so the
    // result does not depend on the host's byte order or alignment.
    void Update(const uint8_t* bytes, size_t size) {
        const auto& t = Crc32Slices;
        auto crc = State;
        for (; size >= 8; bytes += 8, size -= 8) {
            const uint32_t low = crc ^ (uint32_t(bytes[0]) | uint32_t(bytes[1]) << 8 |
                uint32_t(bytes[2]) << 16 | uint32_t(bytes[3]) << 24);
            crc = t[7][low & 0xffu] ^ t[6][(low >> 8) & 0xffu] ^
                t[5][(low >> 16) & 0xffu] ^ t[4][low >> 24] ^
                t[3][bytes[4]] ^ t[2][bytes[5]] ^ t[1][bytes[6]] ^ t[0][bytes[7]];
        }
        for (; size; ++bytes, --size)
            crc = (crc >> 8) ^ Crc32Table[(crc ^ *bytes) & 0xffu];
        State = crc;
    }
    uint32_t Finish() const { return ~State; }
};
// CRC of A followed by B from CRC(A), CRC(B) and B's length, without the
// bytes (zlib's crc32_combine, for this reflected 0xedb88320 CRC-32).
inline uint32_t Crc32Combine(uint32_t first, uint32_t second, uint64_t secondBytes) {
    if (!secondBytes) return first;
    auto times = [](const uint32_t* matrix, uint32_t vector) {
        uint32_t sum = 0;
        for (; vector; vector >>= 1, ++matrix)
            if (vector & 1u) sum ^= *matrix;
        return sum;
    };
    auto square = [&](uint32_t* result, const uint32_t* matrix) {
        for (int n = 0; n < 32; ++n) result[n] = times(matrix, matrix[n]);
    };
    uint32_t even[32], odd[32];
    odd[0] = 0xedb88320u; // the operator for one zero bit
    for (int n = 1; n < 32; ++n) odd[n] = 1u << (n - 1);
    square(even, odd); // two zero bits
    square(odd, even); // four zero bits
    do {
        square(even, odd);
        if (secondBytes & 1u) first = times(even, first);
        secondBytes >>= 1;
        if (!secondBytes) break;
        square(odd, even);
        if (secondBytes & 1u) first = times(odd, first);
        secondBytes >>= 1;
    } while (secondBytes);
    return first ^ second;
}
inline uint32_t Checksum(std::string_view bytes) {
    TChecksum checksum;
    checksum.Update(bytes);
    return checksum.Finish();
}
}
