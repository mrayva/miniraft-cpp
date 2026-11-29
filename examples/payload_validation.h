#pragma once
#include <miniraft/messages.h>
#include <cstring>

// Derived message structs may contain tail padding. Bound from the actual
// payload offset, preserving the existing native-layout wire representation.
template<class T>
void ValidatePayloadRange(const TMessageHolder<T>& message, const char* data, uint64_t size) {
    const auto offset = size_t(data - reinterpret_cast<const char*>(message.Mes));
    if (offset > message->Len || size > message->Len - offset)
        throw TMessageError("Application payload length exceeds message");
}

// Reads the application header which follows TLogEntry. A struct deriving from
// both is padded, so an entry with a short payload is smaller than it and must
// not be cast to it.
template<class THeader>
THeader ReadEntryHeader(const TMessageHolder<TLogEntry>& entry) {
    if (!entry.HasValidExtent() || entry->Type != uint32_t(EMessageType::LOG_ENTRY) ||
        entry->Len < sizeof(TLogEntry) + sizeof(THeader))
        throw TMessageError("Short application log entry");
    THeader header;
    memcpy(&header, entry->Data, sizeof(THeader));
    return header;
}
