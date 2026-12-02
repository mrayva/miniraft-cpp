// Network frames from a peer: TMessageReader then ValidateMessageTree, the
// path every received RPC takes before Raft sees it.
#include <miniraft/net/server.h>
#include <algorithm>
#include <cstring>
#include <vector>

namespace {
struct TStream {
    const uint8_t* Data;
    size_t Size;
    size_t Position = 0;
    NNet::TValueTask<ssize_t> ReadSome(void* out, size_t length) {
        const auto count = std::min(length, Size - Position);
        if (count) memcpy(out, Data + Position, count);
        Position += count;
        co_return count;
    }
};
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    TStream stream{data, size};
    for (int frames = 0; frames < 8 && stream.Position < size; ++frames) {
        try {
            auto task = TMessageReader(stream).Read();
            if (!task.done()) return 0;
            auto message = task.await_resume();
            ValidateMessageTree(message);
        } catch (const std::exception&) {
            return 0;
        }
    }
    return 0;
}
