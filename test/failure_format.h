#pragma once

#include <cstdarg>
#include <cstdio>
#include <string>

// printf-style failure messages for GoogleTest, as in
// FAIL() << FormatFailure("seed %u: ...", seed).
#if defined(__GNUC__)
__attribute__((format(printf, 1, 2)))
#endif
inline std::string FormatFailure(const char* format, ...) {
    va_list args;
    va_start(args, format);
    va_list copy;
    va_copy(copy, args);
    const int size = std::vsnprintf(nullptr, 0, format, copy);
    va_end(copy);
    std::string result(size > 0 ? size_t(size) : 0, '\0');
    if (size > 0) std::vsnprintf(result.data(), result.size() + 1, format, args);
    va_end(args);
    return result;
}
