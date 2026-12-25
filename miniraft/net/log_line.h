#pragma once

#include <iostream>
#include <sstream>
#include <string>

namespace NNet {

// One diagnostic line of the network layer, written to stderr in a single
// write when the object is destroyed: `TLogLine() << "Connected " << name << "\n";`.
// stdout stays free for the embedding program (kv prints its ready line
// there), and since std::cerr is unbuffered, building the line first keeps
// it from interleaving with output of other threads.
class TLogLine {
public:
    TLogLine() = default;
    TLogLine(const TLogLine&) = delete;
    TLogLine& operator=(const TLogLine&) = delete;
    ~TLogLine() {
        const std::string text = Stream.str();
        if (!text.empty()) std::cerr.write(text.data(), static_cast<std::streamsize>(text.size()));
    }

    template<typename T>
    TLogLine& operator<<(const T& value) {
        Stream << value;
        return *this;
    }

private:
    std::ostringstream Stream;
};

} // namespace NNet
